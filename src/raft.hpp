#pragma once

#include "storage.hpp"
#include "tcp.hpp"

#include <chrono>
#include <condition_variable>
#include <random>
#include <thread>

namespace oms {

inline constexpr std::string_view raft_noop = "N";

struct RaftConfig {
    std::string id;
    Endpoint listen;
    std::vector<std::pair<std::string, Endpoint>> peers;
};

class Raft {
public:
    Raft(const std::filesystem::path& wal, RaftConfig config);
    ~Raft();
    Raft(const Raft&) = delete;
    Raft& operator=(const Raft&) = delete;

    uint64_t ready(bool confirm_quorum);
    void propose(const std::string& payload, uint64_t term);
    void confirm_read(uint64_t term);
    void check_leader(uint64_t term) const;
    std::vector<std::string> committed_after(uint64_t applied) const;
    std::string status() const;
    std::string rpc_stats() const;

private:
    using Clock = std::chrono::steady_clock;
    using Lock = std::unique_lock<std::mutex>;
    enum class Role { follower, candidate, leader };
    struct Entry {
        uint64_t term;
        std::string payload;
    };
    struct Peer {
        std::string id;
        Endpoint endpoint;
        uint64_t next = 1;
        Clock::time_point heartbeat{};
        bool pending = false;
        uint64_t match = 0;  // highest log index this follower stored in the current term
        uint64_t read = 0;   // highest read generation it acknowledged in the current term
    };

    void replay(const std::string& membership);
    void reset_deadline();
    void step_down(uint64_t term, const std::string& leader = {});
    void record_vote(uint64_t term, const std::string& vote);
    void append_entry(const Entry& entry);
    void truncate(uint64_t last);
    void commit(uint64_t index);
    void require_leader(uint64_t term = 0) const;
    void wait_for_commit(Lock& lock, uint64_t index, uint64_t term);
    void confirm_read(Lock& lock, uint64_t term);
    void request_replication();
    void stop();
    void run_elections();
    void run_replication(Peer& peer);
    void elect(Lock& lock);
    bool vote_round(Lock& lock, bool pre_vote);
    void replicate(Peer& peer, Lock& lock);
    // Followers that form a majority of the cluster together with this node.
    size_t followers_for_majority() const { return (peers_.size() + 1) / 2; }
    uint64_t reached_by_majority(uint64_t Peer::*progress) const;
    std::string handle(std::string_view line);
    std::string request_vote(const std::vector<std::string>& words, bool pre_vote);
    std::string append_entries(const std::vector<std::string>& words);

    const std::string id_;
    std::vector<Peer> peers_;
    Journal journal_;
    TcpListener listener_;
    std::mt19937 random_;
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<Entry> log_{{0, {}}};
    uint64_t term_ = 0;
    uint64_t committed_ = 0;
    std::string vote_;
    std::string leader_;
    Role role_ = Role::follower;
    Clock::time_point deadline_;
    Clock::time_point leader_contact_until_{};
    uint64_t election_generation_ = 0;
    uint64_t requested_read_ = 0;
    uint64_t confirmed_read_ = 0;
    uint64_t append_rpc_attempts_ = 0;
    uint64_t empty_append_rpc_attempts_ = 0;
    std::atomic_bool stopping_{false};
    std::thread receiver_;
    std::thread election_worker_;
    std::vector<std::thread> replication_workers_;
};

}  // namespace oms
