#include "raft.hpp"
#include "common.hpp"

#include <algorithm>
#include <limits>
#include <memory>

namespace oms {
namespace {

using namespace std::chrono_literals;
constexpr int peer_timeout_ms = 90;
constexpr auto heartbeat_interval = 45ms;
constexpr auto commit_timeout = 1500ms;
constexpr uint64_t batch_size = 32;
constexpr std::string_view no_vote = "-";

}  // namespace

Raft::Raft(const std::filesystem::path& wal, RaftConfig config)
    : id_(std::move(config.id)), journal_(wal), listener_(config.listen),
      random_(std::random_device{}()) {
    require(config.peers.size() >= 2, "RAFT_REQUIRES_AT_LEAST_THREE_NODES");
    std::sort(config.peers.begin(), config.peers.end(),
              [](const auto& first, const auto& second) { return first.first < second.first; });
    auto membership = "M," + id_;
    for (auto& [id, endpoint] : config.peers) {
        membership += "," + id;
        peers_.push_back({std::move(id), std::move(endpoint)});
    }
    // The member list is stored as one log record, which bounds the cluster size.
    require(membership.size() <= max_wal_payload, "RAFT_MEMBERSHIP_TOO_LARGE");
    replay(membership);
    reset_deadline();
    replication_workers_.reserve(peers_.size());
    try {
        receiver_ = std::thread([this] {
            listener_.serve([this](std::string_view line) { return handle(line); }, &stopping_);
        });
        election_worker_ = std::thread([this] { run_elections(); });
        for (auto& peer : peers_) {
            replication_workers_.emplace_back([this, &peer] { run_replication(peer); });
        }
    } catch (...) {
        stop();
        throw;
    }
}

Raft::~Raft() {
    stop();
}

void Raft::stop() {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
    }
    changed_.notify_all();
    if (election_worker_.joinable()) {
        election_worker_.join();
    }
    for (auto& worker : replication_workers_) {
        worker.join();
    }
    if (receiver_.joinable()) {
        receiver_.join();
    }
}

void Raft::replay(const std::string& membership) {
    const auto size = journal_.size();
    if (size == 0) {
        journal_.append(membership);
        return;
    }
    require(journal_.read(1, 1).front().payload == membership, "RAFT_WAL_MEMBERSHIP_MISMATCH");
    for (uint64_t first = 2; first <= size; first += 256) {
        for (const auto& record : journal_.read(first, std::min(size, first + 255))) {
            const std::string_view frame = record.payload;
            require(frame.size() > 2 && frame[1] == ',', "BAD_RAFT_WAL");
            const auto separator = frame.find(',', 2);
            const auto value = number(frame.substr(2, separator == frame.npos ? frame.npos
                                                                              : separator - 2));
            if (frame[0] == 'T') {
                require(separator != frame.npos && value > 0 && value >= term_, "BAD_RAFT_VOTE");
                const auto voter = frame.substr(separator + 1);
                require(voter == no_vote || voter == id_ ||
                            std::any_of(peers_.begin(), peers_.end(), [&](const Peer& peer) {
                                return voter == peer.id;
                            }), "BAD_RAFT_VOTE");
                require(value > term_ || vote_.empty() || vote_ == voter, "BAD_RAFT_VOTE");
                term_ = value;
                vote_ = voter == no_vote ? std::string{} : std::string(voter);
            } else if (frame[0] == 'A') {
                require(separator != frame.npos && separator + 1 < frame.size() &&
                            value > 0 && value <= term_ && value >= log_.back().term, "BAD_RAFT_ENTRY");
                log_.push_back({value, std::string(frame.substr(separator + 1))});
            } else if (frame[0] == 'X') {
                require(separator == frame.npos && committed_ <= value && value < log_.size() - 1,
                        "BAD_RAFT_TRUNCATION");
                log_.resize(value + 1);
            } else if (frame[0] == 'C') {
                require(separator == frame.npos && committed_ < value && value < log_.size(),
                        "BAD_RAFT_COMMIT");
                committed_ = value;
            } else {
                throw CommandError("BAD_RAFT_WAL");
            }
        }
    }
}

void Raft::reset_deadline() {
    const auto delay = std::uniform_int_distribution<int>(300, 550)(random_);
    deadline_ = Clock::now() + std::chrono::milliseconds(delay);
    ++election_generation_;
    changed_.notify_all();
}

void Raft::step_down(uint64_t term, const std::string& leader) {
    if (term > term_) {
        record_vote(term, {});
    }
    role_ = Role::follower;
    leader_ = leader;
    reset_deadline();
    leader_contact_until_ = leader.empty() ? Clock::time_point{} : deadline_;
}

void Raft::record_vote(uint64_t term, const std::string& vote) {
    journal_.append("T," + std::to_string(term) + "," + (vote.empty() ? "-" : vote));
    term_ = term;
    vote_ = vote;
}

void Raft::append_entry(const Entry& entry) {
    journal_.append("A," + std::to_string(entry.term) + "," + entry.payload);
    log_.push_back(entry);
}

void Raft::truncate(uint64_t last) {
    require(last >= committed_, "RAFT_COMMITTED_CONFLICT");
    journal_.append("X," + std::to_string(last));
    log_.resize(last + 1);
}

void Raft::commit(uint64_t index) {
    if (index > committed_) {
        journal_.append("C," + std::to_string(index));
        committed_ = index;
        changed_.notify_all();
    }
}

void Raft::require_leader(uint64_t term) const {
    if (role_ != Role::leader || (term != 0 && term_ != term)) {
        throw CommandError("NOT_LEADER " + (leader_.empty() ? "-" : leader_));
    }
}

void Raft::check_leader(uint64_t term) const {
    std::lock_guard lock(mutex_);
    require_leader(term);
}

void Raft::wait_for_commit(Lock& lock, uint64_t index, uint64_t term) {
    const auto ready = changed_.wait_for(lock, commit_timeout, [&] {
        return committed_ >= index || role_ != Role::leader || term_ != term;
    });
    require_leader(term);
    require(ready, "RAFT_NO_QUORUM");
}

uint64_t Raft::ready(bool confirm_quorum) {
    Lock lock(mutex_);
    require_leader();
    const auto term = term_;
    // Resolve any earlier proposal before the OMS validates a new command.
    wait_for_commit(lock, log_.size() - 1, term);
    if (confirm_quorum) {
        confirm_read(lock, term);
    }
    return term;
}

void Raft::confirm_read(uint64_t term) {
    Lock lock(mutex_);
    confirm_read(lock, term);
}

void Raft::confirm_read(Lock& lock, uint64_t term) {
    require_leader(term);
    require(log_[committed_].term == term, "RAFT_CURRENT_TERM_UNCOMMITTED");
    // The OMS applies the committed prefix after this returns. Only an RPC sent
    // after this generation was issued can confirm leadership for the read.
    const auto generation = ++requested_read_;
    request_replication();
    const auto ready = changed_.wait_for(lock, commit_timeout, [&] {
        return confirmed_read_ >= generation || role_ != Role::leader || term_ != term;
    });
    require_leader(term);
    require(ready, "RAFT_NO_QUORUM");
}

void Raft::propose(const std::string& payload, uint64_t term) {
    Lock lock(mutex_);
    require_leader(term);
    append_entry({term, payload});
    request_replication();
    wait_for_commit(lock, log_.size() - 1, term);
}

std::vector<std::string> Raft::committed_after(uint64_t applied) const {
    std::lock_guard lock(mutex_);
    std::vector<std::string> entries;
    entries.reserve(committed_ - applied);
    for (auto index = applied + 1; index <= committed_; ++index) {
        entries.push_back(log_[index].payload);
    }
    return entries;
}

std::string Raft::status() const {
    std::lock_guard lock(mutex_);
    const auto role = role_ == Role::leader ? "LEADER" :
                      role_ == Role::candidate ? "CANDIDATE" : "FOLLOWER";
    return std::string("OK RAFT ") + role + " " + std::to_string(term_) + " " +
           (leader_.empty() ? "-" : leader_) + " " + std::to_string(committed_) + " " +
           std::to_string(log_.size() - 1);
}

std::string Raft::rpc_stats() const {
    std::lock_guard lock(mutex_);
    return "OK RAFT_STATS " + std::to_string(append_rpc_attempts_) + " " +
           std::to_string(empty_append_rpc_attempts_);
}

void Raft::request_replication() {
    for (auto& peer : peers_) {
        peer.pending = true;
    }
    changed_.notify_all();
}

void Raft::run_elections() {
    Lock lock(mutex_);
    while (!stopping_) {
        if (role_ == Role::leader) {
            changed_.wait(lock);
        } else if (Clock::now() < deadline_) {
            changed_.wait_until(lock, deadline_);
        } else {
            elect(lock);
        }
    }
}

void Raft::run_replication(Peer& peer) {
    Lock lock(mutex_);
    while (!stopping_) {
        if (role_ != Role::leader) {
            changed_.wait(lock);
        } else if (!peer.pending && Clock::now() < peer.heartbeat) {
            changed_.wait_until(lock, peer.heartbeat);
        } else {
            peer.pending = false;
            peer.heartbeat = Clock::now() + heartbeat_interval;
            replicate(peer, lock);
        }
    }
}

void Raft::elect(Lock& lock) {
    if (term_ == std::numeric_limits<uint64_t>::max()) {
        throw std::runtime_error("Raft term exhausted");
    }
    reset_deadline();
    if (!vote_round(lock, true)) {
        return;
    }
    record_vote(term_ + 1, id_);
    role_ = Role::candidate;
    leader_.clear();
    leader_contact_until_ = {};
    reset_deadline();
    if (!vote_round(lock, false)) {
        return;
    }
    for (auto& follower : peers_) {
        follower.next = log_.size();
        follower.match = 0;
        follower.read = 0;
    }
    append_entry({term_, std::string(raft_noop)});
    role_ = Role::leader;
    leader_ = id_;
    request_replication();
}

bool Raft::vote_round(Lock& lock, bool pre_vote) {
    const auto starting_term = term_;
    const auto campaign = election_generation_;
    const auto requested_term = pre_vote ? term_ + 1 : term_;
    const auto command = pre_vote ? "RAFT_PRE_VOTE " : "RAFT_VOTE ";
    const auto frame = command + std::to_string(requested_term) + " " + id_ + " " +
                       std::to_string(log_.size() - 1) + " " + std::to_string(log_.back().term);

    // Ask every peer at once, so unreachable members cannot stretch a round past
    // one RPC timeout. Callers own their state because the round can finish first.
    struct Tally {
        std::mutex mutex;
        std::condition_variable changed;
        size_t outstanding = 0;
        size_t grants = 0;
        uint64_t newest_term = 0;
    };
    const auto tally = std::make_shared<Tally>();
    tally->outstanding = peers_.size();
    for (const auto& peer : peers_) {
        std::thread([tally, endpoint = peer.endpoint, frame, pre_vote, starting_term] {
            uint64_t response_term = 0;
            bool granted = false;
            try {
                const auto reply = split(request(endpoint, frame, peer_timeout_ms));
                require(reply.size() == 3 && reply[0] == "OK" &&
                            (reply[2] == "0" || reply[2] == "1"), "BAD_RAFT_VOTE_REPLY");
                response_term = number(reply[1]);
                granted = reply[2] == "1";
            } catch (const std::exception&) {
            }
            std::lock_guard guard(tally->mutex);
            --tally->outstanding;
            tally->newest_term = std::max(tally->newest_term, response_term);
            if (granted && (pre_vote || response_term == starting_term)) {
                ++tally->grants;
            }
            tally->changed.notify_one();
        }).detach();
    }

    const auto needed = followers_for_majority();
    lock.unlock();
    size_t grants = 0;
    uint64_t newest_term = 0;
    {
        std::unique_lock guard(tally->mutex);
        tally->changed.wait(guard, [&] {
            return tally->grants >= needed || tally->newest_term > starting_term ||
                   tally->outstanding == 0;
        });
        grants = tally->grants;
        newest_term = tally->newest_term;
    }
    lock.lock();
    if (newest_term > term_) {
        step_down(newest_term);
    }
    if (term_ != starting_term || election_generation_ != campaign || stopping_) {
        return false;
    }
    return grants >= needed;
}

uint64_t Raft::reached_by_majority(uint64_t Peer::*progress) const {
    std::vector<uint64_t> values;
    values.reserve(peers_.size());
    for (const auto& peer : peers_) {
        values.push_back(peer.*progress);
    }
    std::sort(values.rbegin(), values.rend());
    return values[followers_for_majority() - 1];
}

void Raft::replicate(Peer& peer, Lock& lock) {
    const auto sending_term = term_;
    const auto read_generation = requested_read_;
    const auto previous = peer.next - 1;
    const auto last = std::min(previous + batch_size, static_cast<uint64_t>(log_.size() - 1));
    auto frame = "RAFT_APPEND " + std::to_string(term_) + " " + id_ + " " +
                 std::to_string(previous) + " " + std::to_string(log_[previous].term) + " " +
                 std::to_string(committed_);
    for (auto index = previous + 1; index <= last; ++index) {
        frame += " " + std::to_string(log_[index].term) + "#" + log_[index].payload;
    }
    ++append_rpc_attempts_;
    if (last == previous) {
        ++empty_append_rpc_attempts_;
    }

    uint64_t response_term = 0;
    uint64_t index = 0;
    bool appended = false;
    lock.unlock();
    try {
        const auto reply = split(request(peer.endpoint, frame, peer_timeout_ms));
        require(reply.size() == 4 && reply[0] == "OK" &&
                    (reply[2] == "0" || reply[2] == "1"), "BAD_RAFT_APPEND_REPLY");
        response_term = number(reply[1]);
        index = number(reply[3]);
        appended = reply[2] == "1";
        require(!appended || index == last, "BAD_RAFT_APPEND_REPLY");
    } catch (const TransportError&) {
        lock.lock();
        return;
    } catch (const CommandError&) {
        lock.lock();
        return;
    }

    lock.lock();
    if (response_term > term_) {
        step_down(response_term);
    }
    if (role_ != Role::leader || term_ != sending_term || response_term != term_) {
        return;
    }
    if (!appended) {
        if (peer.next > 1) {
            peer.next = std::max<uint64_t>(1, std::min(index, peer.next - 1));
            peer.pending = true;
        }
        return;
    }
    peer.next = index + 1;

    peer.match = std::max(peer.match, index);
    peer.read = std::max(peer.read, read_generation);
    // The leader already has these entries, so it counts toward every majority.
    // Entries from earlier terms become committed through an entry in this term.
    const auto agreed = reached_by_majority(&Peer::match);
    if (agreed > committed_ && log_[agreed].term == term_) {
        // The next append or heartbeat carries the commit to followers.
        commit(agreed);
    }
    const auto confirmed = reached_by_majority(&Peer::read);
    if (confirmed > confirmed_read_) {
        confirmed_read_ = confirmed;
        changed_.notify_all();
    }
    if (peer.next < log_.size()) {
        peer.pending = true;
    }
}

std::string Raft::handle(std::string_view line) {
    const auto words = split(line);
    require(words.size() >= 3 && std::any_of(peers_.begin(), peers_.end(), [&](const Peer& peer) {
        return peer.id == words[2];
    }), "BAD_RAFT_MEMBER");
    if (words[0] == "RAFT_VOTE" || words[0] == "RAFT_PRE_VOTE") {
        return request_vote(words, words[0] == "RAFT_PRE_VOTE");
    }
    require(words[0] == "RAFT_APPEND", "BAD_RAFT_COMMAND");
    return append_entries(words);
}

std::string Raft::request_vote(const std::vector<std::string>& words, bool pre_vote) {
    require(words.size() == 5, "BAD_RAFT_VOTE");
    const auto candidate_term = number(words[1]);
    const auto candidate_index = number(words[3]);
    const auto last_term = number(words[4]);
    require(candidate_term > 0 && last_term <= candidate_term, "BAD_RAFT_VOTE");
    std::lock_guard lock(mutex_);
    const auto fresh = last_term > log_.back().term ||
                       (last_term == log_.back().term && candidate_index >= log_.size() - 1);
    if (pre_vote) {
        const auto active_leader = role_ == Role::leader || Clock::now() < leader_contact_until_;
        const auto granted = candidate_term > term_ && fresh && !active_leader;
        return "OK " + std::to_string(term_) + (granted ? " 1" : " 0");
    }
    if (candidate_term > term_) {
        step_down(candidate_term);
    }
    const auto granted = candidate_term == term_ && fresh &&
                         (vote_.empty() || vote_ == words[2]);
    if (granted) {
        if (vote_.empty()) {
            record_vote(term_, words[2]);
        }
        reset_deadline();
    }
    return "OK " + std::to_string(term_) + (granted ? " 1" : " 0");
}

std::string Raft::append_entries(const std::vector<std::string>& words) {
    require(words.size() >= 6 && words.size() <= 6 + batch_size, "BAD_RAFT_APPEND");
    const auto leader_term = number(words[1]);
    const auto previous = number(words[3]);
    const auto previous_term = number(words[4]);
    const auto leader_commit = number(words[5]);
    require(leader_term > 0 && previous_term <= leader_term, "BAD_RAFT_APPEND");
    auto preceding_term = previous_term;
    std::vector<Entry> entries;
    for (size_t offset = 6; offset < words.size(); ++offset) {
        const auto fields = split(words[offset], '#');
        require(fields.size() == 2 && fields[1].size() <= 384, "BAD_RAFT_ENTRY");
        const auto term = number(fields[0]);
        require(term > 0 && term >= preceding_term && term <= leader_term, "BAD_RAFT_ENTRY");
        entries.push_back({term, fields[1]});
        preceding_term = term;
    }

    std::lock_guard lock(mutex_);
    if (leader_term < term_) {
        return "OK " + std::to_string(term_) + " 0 " + std::to_string(log_.size());
    }
    step_down(leader_term, words[2]);
    const auto response = "OK " + std::to_string(term_);
    if (previous >= log_.size()) {
        return response + " 0 " + std::to_string(log_.size());
    }
    if (log_[previous].term != previous_term) {
        auto conflict = previous;
        while (conflict > 0 && log_[conflict - 1].term == log_[previous].term) {
            --conflict;
        }
        return response + " 0 " + std::to_string(conflict);
    }
    auto index = previous;
    for (const auto& entry : entries) {
        ++index;
        if (index < log_.size()) {
            if (log_[index].term == entry.term) {
                require(log_[index].payload == entry.payload, "RAFT_ENTRY_CONFLICT");
                continue;
            }
            truncate(index - 1);
        }
        append_entry(entry);
    }
    // Stop at the prefix this message actually matched, even if our log has a longer suffix.
    commit(std::min(leader_commit, index));
    return response + " 1 " + std::to_string(index);
}

}  // namespace oms
