#include "common.hpp"
#include "services.hpp"

#include <csignal>
#include <iostream>
#include <map>

namespace {

const char* usage =
    "usage:\n"
    "  oms exchange --listen IPv4:port --wal FILE [--max-quantity N]\n"
    "  oms node --listen IPv4:port --wal FILE --exchange IPv4:port\n"
    "           [--role primary|backup] [--peer IPv4:port] [--mode sync|async]\n"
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
            oms::require(flags.empty() && max_quantity > 0, "BAD_EXCHANGE_OPTIONS");
            oms::run_exchange(listen, wal, max_quantity);
        } else {
            const auto exchange = oms::Endpoint::parse(option(flags, "--exchange"));
            const auto role = option(flags, "--role", "primary");
            const auto mode = option(flags, "--mode", "sync");
            const auto peer_address = option(flags, "--peer");
            std::optional<oms::Endpoint> peer;
            if (!peer_address.empty()) {
                peer = oms::Endpoint::parse(peer_address);
                oms::require(peer->address != listen.address || peer->port != listen.port,
                             "PEER_IS_LOCAL_NODE");
            }
            oms::require(flags.empty() && (role == "primary" || role == "backup") &&
                            (mode == "sync" || mode == "async"), "BAD_NODE_OPTIONS");
            oms::run_oms(listen, wal, exchange,
                         role == "primary" ? oms::Role::primary : oms::Role::backup, peer,
                         mode == "sync" ? oms::Mode::sync : oms::Mode::async);
        }
    } catch (const std::exception& error) {
        std::cerr << "oms: " << error.what() << '\n';
        return 1;
    }
}
