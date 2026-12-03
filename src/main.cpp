#include "common.hpp"
#include "services.hpp"

#include <csignal>
#include <iostream>
#include <map>

namespace {

const char* usage =
    "usage:\n"
    "  oms exchange --listen IPv4:port --wal FILE [--max-quantity N] [--gateway-session ID]\n"
    "  oms node --listen IPv4:port --wal FILE --exchange IPv4:port\n"
    "           [--role primary|backup] [--peer IPv4:port] [--mode sync|async] [--venue-recovery on]\n"
    "  oms node --listen IPv4:port --wal FILE --exchange IPv4:port\n"
    "           --raft-id ID --raft-listen IPv4:port --raft-peers ID@IPv4:port,ID@IPv4:port\n"
    "           [--venue-recovery on] [--gateway-session ID] [--snapshot-page-size 1..32]\n"
    "           [--selective-recovery on]\n"
    "           [--risk-max-quantity N] [--risk-min-price N] [--risk-max-price N]\n"
    "           [--risk-max-notional N] [--risk-max-exposure N] [--risk-max-desk-exposure N]\n"
    "  oms rpc IPv4:port COMMAND [ARGS...]\n";

using Flags = std::map<std::string, std::string>;

Flags parse_flags(int argc, char** argv) {
    oms::require(argc % 2 == 0, "EXPECTED_FLAG_VALUE_PAIRS");
    Flags flags;
    for (int i = 2; i < argc; i += 2) {
        oms::require(flags.try_emplace(argv[i], argv[i + 1]).second, "REPEATED_FLAG");
    }
    return flags;
}

std::string option(Flags& flags, const std::string& key, std::string fallback = {}) {
    auto found = flags.extract(key);
    if (found.empty()) {
        return fallback;
    }
    oms::require(!found.mapped().empty(), "EMPTY_FLAG");
    return std::move(found.mapped());
}

bool same_endpoint(const oms::Endpoint& first, const oms::Endpoint& second) {
    return first.address == second.address && first.port == second.port;
}

std::optional<oms::RaftConfig> raft_options(Flags& flags, const oms::Endpoint& client,
                                           const oms::Endpoint& exchange) {
    const auto id = option(flags, "--raft-id");
    const auto listen = option(flags, "--raft-listen");
    const auto peers = option(flags, "--raft-peers");
    if (id.empty() && listen.empty() && peers.empty()) {
        return std::nullopt;
    }
    oms::require(!id.empty() && !listen.empty() && !peers.empty(), "EXPECTED_RAFT_OPTIONS");
    oms::require(!flags.contains("--role") && !flags.contains("--mode") && !flags.contains("--peer"),
                 "RAFT_INCOMPATIBLE_WITH_PRIMARY_BACKUP_OPTIONS");
    oms::check_id(id);
    oms::require(id != "-", "BAD_RAFT_ID");
    oms::RaftConfig config{id, oms::Endpoint::parse(listen), {}};
    oms::require(!same_endpoint(config.listen, client) && !same_endpoint(config.listen, exchange),
                 "BAD_RAFT_LISTEN");
    const auto peer_list = oms::split(peers, ',');
    oms::require(peer_list.size() == 2, "RAFT_REQUIRES_THREE_NODES");
    for (const auto& peer : peer_list) {
        const auto parts = oms::split(peer, '@');
        oms::require(parts.size() == 2, "EXPECTED_RAFT_PEER");
        oms::check_id(parts[0]);
        oms::require(parts[0] != id && parts[0] != "-", "BAD_RAFT_PEER_ID");
        const auto endpoint = oms::Endpoint::parse(parts[1]);
        oms::require(!same_endpoint(endpoint, client) && !same_endpoint(endpoint, exchange) &&
                         !same_endpoint(endpoint, config.listen), "BAD_RAFT_PEER_ENDPOINT");
        if (!config.peers.empty()) {
            oms::require(parts[0] != config.peers.front().first &&
                             !same_endpoint(endpoint, config.peers.front().second),
                         "DUPLICATE_RAFT_PEER");
        }
        config.peers.emplace_back(parts[0], endpoint);
    }
    return config;
}

oms::VenueConfig venue_options(Flags& flags, bool raft) {
    oms::VenueConfig config;
    const auto recovery = option(flags, "--venue-recovery", "off");
    oms::require(recovery == "on" || recovery == "off", "BAD_VENUE_RECOVERY_OPTION");
    config.gateway_session = option(flags, "--gateway-session");
    config.recovery = recovery == "on" || !config.gateway_session.empty();
    const auto selective = option(flags, "--selective-recovery", "off");
    oms::require(selective == "on" || selective == "off", "BAD_SELECTIVE_RECOVERY_OPTION");
    config.selective_recovery = selective == "on";
    oms::require(!config.selective_recovery || (raft && !config.gateway_session.empty()),
                 "SELECTIVE_RECOVERY_REQUIRES_FENCED_RAFT");
    config.snapshot_page = oms::number(option(flags, "--snapshot-page-size", "1"));
    oms::require(config.snapshot_page >= 1 &&
                     config.snapshot_page <= oms::VenueConfig::max_snapshot_page,
                 "BAD_SNAPSHOT_PAGE_SIZE");
    if (config.gateway_session.empty()) {
        return config;
    }
    oms::require(raft, "GATEWAY_REQUIRES_RAFT");
    oms::check_id(config.gateway_session);
    auto& limits = config.limits;
    const auto desk_limit = option(flags, "--risk-max-desk-exposure");
    if (!desk_limit.empty()) {
        limits.desk_limit = oms::number(desk_limit);
        oms::require(*limits.desk_limit > 0, "BAD_RISK_LIMIT");
    }
    limits.max_quantity = oms::number(option(flags, "--risk-max-quantity", "1000"));
    limits.min_price = oms::number(option(flags, "--risk-min-price", "1"));
    limits.max_price = oms::number(option(flags, "--risk-max-price", "100000"));
    limits.max_notional = oms::number(option(flags, "--risk-max-notional", "1000000"));
    limits.max_exposure = oms::number(option(flags, "--risk-max-exposure", "2000"));
    oms::require(limits.max_quantity > 0 && limits.min_price > 0 &&
                     limits.min_price <= limits.max_price && limits.max_notional > 0 &&
                     limits.max_exposure > 0, "BAD_RISK_LIMIT");
    return config;
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);
    if (argc < 2 || std::string_view(argv[1]) == "--help") {
        std::cout << usage;
        return argc < 2 ? 1 : 0;
    }
    try {
        const std::string_view command = argv[1];
        if (command == "rpc") {
            oms::require(argc >= 4, "EXPECTED_ENDPOINT_AND_COMMAND");
            auto frame = std::string(argv[3]);
            for (int i = 4; i < argc; ++i) {
                frame += " ";
                frame += argv[i];
            }
            const auto response = oms::request(oms::Endpoint::parse(argv[2]), frame, 30000);
            std::cout << response << '\n';
            return response == "OK" || response.starts_with("OK ") ? 0 : 1;
        }
        oms::require(command == "exchange" || command == "node", "UNKNOWN_COMMAND");
        auto flags = parse_flags(argc, argv);
        const auto listen = oms::Endpoint::parse(option(flags, "--listen"));
        const auto wal = option(flags, "--wal");
        oms::require(!wal.empty(), "EXPECTED_WAL_PATH");
        if (command == "exchange") {
            const auto max_quantity = oms::number(option(flags, "--max-quantity", "1000"));
            const auto gateway_session = option(flags, "--gateway-session");
            if (!gateway_session.empty()) {
                oms::check_id(gateway_session);
            }
            oms::require(flags.empty() && max_quantity > 0, "BAD_EXCHANGE_OPTIONS");
            oms::run_exchange(listen, wal, max_quantity, gateway_session);
        } else {
            const auto exchange = oms::Endpoint::parse(option(flags, "--exchange"));
            auto raft = raft_options(flags, listen, exchange);
            auto venue = venue_options(flags, raft.has_value());
            const auto role = option(flags, "--role", "primary");
            const auto mode = option(flags, "--mode", "sync");
            const auto peer_address = option(flags, "--peer");
            std::optional<oms::Endpoint> peer;
            if (!peer_address.empty()) {
                peer = oms::Endpoint::parse(peer_address);
                oms::require(!same_endpoint(*peer, listen), "PEER_IS_LOCAL_NODE");
            }
            oms::require(flags.empty() && (role == "primary" || role == "backup") &&
                            (mode == "sync" || mode == "async"), "BAD_NODE_OPTIONS");
            oms::run_oms(listen, wal, exchange,
                         role == "primary" ? oms::Role::primary : oms::Role::backup, peer,
                         mode == "sync" ? oms::Mode::sync : oms::Mode::async, std::move(raft),
                         std::move(venue));
        }
    } catch (const std::exception& error) {
        std::cerr << "oms: " << error.what() << '\n';
        return 1;
    }
}
