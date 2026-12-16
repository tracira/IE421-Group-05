# Fault-Tolerant Order Management System

IE 421 Group 05 built a C++20 order management system (OMS) that processes submissions, cancellations, and execution reports over TCP. It uses a write-ahead log (WAL) to recover after a crash. It supports synchronous and asynchronous primary-backup replication and Raft consensus across three or more nodes. A simulated exchange and synthetic workloads let you run the full system on one machine.

**Starting with only this README and the Makefile?** Go to the [rebuild specification](#rebuild-specification). It defines the implementation order, persistent formats, protocols, test cases and expected behavior.

[Run locally](#quick-start) · [Deploy a cluster](#get-started-with-any-cluster-size) · [Commands](#command-reference) · [Rebuild](#rebuild-specification) · [Dashboard API](#dashboard-and-incident-controller) · [Acceptance tests](#test-plan-for-a-clean-rebuild) · [Runnable check](#executable-acceptance-check) · [Experiments](#experiments-and-output-files)

## Quick start

You need a C++20 compiler and Make. The supplied build targets macOS and Linux. The integration tests and benchmark also use Python 3.10 or later and require local TCP sockets.

```sh
git clone https://github.com/tracira/IE421-Group-05.git
cd IE421-Group-05
make
make test
```

The executable is `build/oms`. Run `build/oms --help` for process and client options.

Run `make dashboard` and open [Guided incident](http://127.0.0.1:8421/) or [One-click demo](http://127.0.0.1:8421/demo). Each run starts a private cluster. Watch a ten-unit buy lose its acknowledgment and recover with four units filled, six working, and ten reserved. Stop the dashboard with Ctrl+C.

For a live walkthrough covering risk checks, a lost acknowledgment, automatic failover, and stale-writer fencing, follow the [demo and presentation guide](DEMO.md). The [technical report](REPORT.md) includes the system design, benchmark methodology, and results.

## Get started with any cluster size

A Raft cluster needs at least three members. The OMS has no separate size setting: a cluster is each node plus the members listed in its `--raft-peers`. Consensus requires a communicating majority. Trading also requires venue access.

| Members | Majority | Failures tolerated |
| ---: | ---: | ---: |
| 3 | 2 | 1 |
| 5 | 3 | 2 |
| 7 | 4 | 3 |
| 10 | 6 | 4 |

Choose the size when you create a cluster. A WAL records the member list, so an existing cluster cannot be resized. Pick either option below.

### Option 1: local processes

Run `make`, then run these blocks in one `bash` or `zsh` terminal from the repository root. Set `N` to the number of nodes. Each size gets its own WAL directory, and the nodes are named `n1`, `n2`, and so on.

```sh
N=5
dir=build/cluster-$N
mkdir -p "$dir"

build/oms exchange --listen 127.0.0.1:27101 --wal "$dir/exchange.wal" --gateway-session desk &

for i in $(seq 1 $N); do
  peers=""
  for j in $(seq 1 $N); do
    if [ "$j" -ne "$i" ]; then
      peers="$peers${peers:+,}n$j@127.0.0.1:$((27210 + j))"
    fi
  done
  build/oms node --listen "127.0.0.1:$((27110 + i))" --wal "$dir/n$i.wal" \
    --exchange 127.0.0.1:27101 --gateway-session desk --raft-id "n$i" \
    --raft-listen "127.0.0.1:$((27210 + i))" --raft-peers "$peers" &
done
```

Show every node's role and remember the leader's client address. If no node reports `LEADER` yet, run the block again.

```sh
leader=""
for i in $(seq 1 $N); do
  addr=127.0.0.1:$((27110 + i))
  line=$(build/oms rpc "$addr" STATUS 2>&1)
  echo "n$i  $line"
  case "$line" in *" LEADER "*) leader=$addr ;; esac
done
echo "leader: $leader"
```

Submit a 10-unit order and fill 4 units at the exchange. The last command returns `OK order1 PARTIAL 4 10 2`.

```sh
build/oms rpc "$leader" READY
build/oms rpc "$leader" SUBMIT r1 order1 10 ES BUY 100
build/oms rpc 127.0.0.1:27101 FILL f1 order1 4
build/oms rpc "$leader" RECONCILE
build/oms rpc "$leader" GET order1
```

To try failover, stop the leader.

```sh
pkill -f "$dir/n$(( ${leader##*:} - 27110 )).wal"
```

Run the role block again until another node leads, then check that it has the order.

```sh
build/oms rpc "$leader" READY
build/oms rpc "$leader" GET order1
```

Stop every process before you try another size. Delete the WAL directory if you want to repeat the same size from an empty state.

```sh
pkill -f "$dir/"
```

### Option 2: one Linux VM per node

This option needs Vagrant and VirtualBox. The [Vagrantfile](Vagrantfile) supports 3 to 10 nodes plus one exchange VM. Nodes take their names in this order: `alpha bravo charlie delta echo foxtrot golf hotel india juliett`. `OMS_NODES` sets the node count (default 3) and `OMS_MEMORY` sets the memory of each VM in MB (default 1536). Each VM also gets 2 virtual CPUs. Ten nodes at 1024 MB need about 11 GB of memory.

For five nodes, set both variables and name every VM. A plain `vagrant up` starts only the single `test` VM.

```sh
export OMS_NODES=5
export OMS_MEMORY=1024
vagrant up exchange alpha bravo charlie delta echo
vagrant ssh exchange
```

Inside the exchange VM, set `N` to the same node count and show the roles. The first node is `192.168.56.11`, the second `.12`, and so on.

```sh
N=5
oms=/vagrant/build/oms
leader=""
for ip in $(seq 11 $((10 + N))); do
  addr=192.168.56.$ip:27111
  line=$(timeout 2 $oms rpc "$addr" STATUS 2>&1)
  echo "$addr  ${line:-(no response)}"
  case "$line" in *" LEADER "*) leader=$addr ;; esac
done
echo "leader: $leader"
```

Place the same order. The last command returns `OK order1 PARTIAL 4 10 2`.

```sh
$oms rpc "$leader" READY
$oms rpc "$leader" SUBMIT r1 order1 10 ES BUY 100
$oms rpc 192.168.56.10:27101 FILL f1 order1 4
$oms rpc "$leader" RECONCILE
$oms rpc "$leader" GET order1
```

Type `exit` to return to your own machine. `vagrant halt` shuts the VMs down and keeps their data. To change the size, delete the exchange together with the old nodes, then create the new cluster.

```sh
vagrant destroy -f exchange alpha bravo charlie delta echo
export OMS_NODES=7
vagrant up exchange alpha bravo charlie delta echo foxtrot golf
```

- Set `OMS_NODES` again in every new terminal. Without it, Vagrant assumes three nodes and skips the rest.
- If startup is interrupted, run the same `vagrant up` command with `--provision` added.
- For more than 10 VMs, add names to `NAMES` in the Vagrantfile.

## Architecture

The two-node primary-backup deployment uses this layout.

```mermaid
flowchart LR
    Client["Client or workload driver"] -->|"Order commands and reports"| Primary["Primary OMS"]
    Client -->|"Generate fills"| Exchange["Simulated exchange"]
    Primary <-->|"Submit, cancel, fetch reports"| Exchange
    Primary -->|"Ordered WAL records"| Backup["Backup OMS"]
    Primary --> PrimaryWAL[("Primary WAL")]
    Backup --> BackupWAL[("Backup WAL")]
    Exchange --> ExchangeWAL[("Exchange WAL")]
```

| Mode | When the OMS can report success | Behavior during a replication link outage |
| --- | --- | --- |
| WAL only | The intent and resulting reports have been persisted locally. | The node recovers from its own WAL after restart. |
| Synchronous | The primary and backup have persisted the relevant WAL records. The backup must persist the intent before the primary sends it to the exchange. | A new submission that cannot replicate returns `ERR UNAVAILABLE` before going to the exchange. |
| Asynchronous | The primary has persisted the relevant records. A worker replicates them in the background. | The primary can acknowledge new orders. A promoted backup can lack orders from the unreplicated suffix. |

The backup validates the preceding log digest and overlapping entries before extending its log. If a replication response goes missing, the primary queries the backup's log position and resumes from the verified prefix. `SYNC` checks the live backup and waits for the current prefix to reach it.

## Run the system

Create a directory for the demo WALs, then start the exchange, backup, and primary in three terminals.

```sh
mkdir -p build/demo

# Terminal 1 — exchange
build/oms exchange --listen 127.0.0.1:27001 --wal build/demo/exchange.wal

# Terminal 2 — backup
build/oms node --listen 127.0.0.1:27003 --wal build/demo/backup.wal \
  --exchange 127.0.0.1:27001 --role backup

# Terminal 3 — primary
build/oms node --listen 127.0.0.1:27002 --wal build/demo/primary.wal \
  --exchange 127.0.0.1:27001 --peer 127.0.0.1:27003 --mode sync
```

Use `--mode async` on the primary for background replication. Omit `--peer` for WAL-only mode. Use `--max-quantity N` on the exchange to change the rejection threshold, which defaults to 1,000.

In a fourth terminal, submit an order, generate a partial fill, and cancel the remainder.

```sh
build/oms rpc 127.0.0.1:27002 SUBMIT submit1 order1 10
build/oms rpc 127.0.0.1:27001 FILL fill1 order1 4
build/oms rpc 127.0.0.1:27002 REPORT order1 2 PARTIAL 4
build/oms rpc 127.0.0.1:27002 CANCEL cancel1 order1
build/oms rpc 127.0.0.1:27003 GET order1
```

The simulator's `FILL` response is `OK R order1 2 PARTIAL 4`. The driver forwards the report to the OMS. The final read returns `OK order1 CANCELLED 4 10 3`, which means 4 of the original 10 units were filled and the last exchange report has sequence 3. Repeat the demo with fresh request and order IDs or a fresh WAL directory.

## Command reference

Run `build/oms rpc <address:port> <command>`. Endpoints use IPv4 addresses. Request IDs and order IDs are 1–64 characters and may contain ASCII letters, digits, hyphens, underscores, and periods. Use a distinct request ID for each new operation and reuse it with identical arguments on retry.

| Command | Target | Behavior |
| --- | --- | --- |
| `SUBMIT <request_id> <order_id> <quantity>` | Primary | Logs and submits an order. An exchange rejection appears as order state `REJECTED`. |
| `CANCEL <request_id> <order_id>` | Primary | Logs a cancellation request and applies the exchange reports. |
| `REPORT <order_id> <sequence> <state> <cumulative_filled>` | Primary | Applies the next report in sequence. An identical report can be replayed safely. |
| `GET <order_id>` | OMS node or exchange | Returns the order's state on that process. A backup read can lag the primary. |
| `STATUS` | OMS node or exchange | Shows the process role and its log or exchange counters. |
| `RAFT_STATS` | Raft node | Returns outbound AppendEntries attempts and the subset that carried no log entries since this process started. |
| `RECONCILE [order_id]` | Primary | Fetches missing reports and retries unresolved intents for one order or all orders in the OMS log. |
| `READY` | Leader or primary with venue recovery | Checks that reconciliation and the venue connection permit new submissions. |
| `RISK <instrument>` | Leader or primary with venue recovery | Shows committed net fills, working buy and sell quantities, and reserved exposure. |
| `SYNC` | Primary with a backup | Checks the live backup and waits for it to persist the current WAL prefix. |
| `PROMOTE` | Backup | Records the role change on disk and runs reconciliation. Fence the old primary first. |
| `FILL <request_id> <order_id> <quantity>` | Exchange | Applies a simulated fill and returns the execution report. The quantity is the incremental fill. |
| `DROP_NEXT SUBMIT` or `DROP_NEXT CANCEL` | Exchange | Drops the next successful reply after the exchange records the operation. |

An order view is `OK <order_id> <state> <cumulative_filled> <original_quantity> <last_sequence>`. While an exchange decision is pending, the OMS can return `PENDING_NEW` or `PENDING_CANCEL`. Exchange report states are `OPEN`, `PARTIAL`, `FILLED`, `CANCELLED`, and `REJECTED`.

A clean bulk reconciliation returns `OK <succeeded>`. An order-specific failure produces `OK <succeeded> FAILED <failed> <order_id>=<error> ...` and the scan continues. The reply includes up to 100 failure details and an `OMITTED <count>` field when more failures occurred. The process logs every failed order. A transport outage stops the scan and returns `ERR UNAVAILABLE`.

## Crash recovery and controlled failover

The OMS writes each intent to its WAL before contacting the exchange. It also journals accepted execution reports. Each process locks its WAL and calls `fsync` before acknowledging appended records at that node. New `OMS2` records checksum the header before recovery trusts the length and checksum the payload separately. Complete `OMS1` records still replay. Recovery truncates an interrupted `OMS2` tail and refuses a corrupted header or an ambiguous partial payload in an `OMS1` record. Startup replays the log and reconciles known orders. If an exchange reply goes missing, retry the original request with the same ID and arguments. The exchange journals its decisions and can return the original receipt after a restart.

To fail over the synchronous demo, stop the old primary in terminal 3. In a partition, fence that process from clients and the exchange before promoting the backup. Then run these commands and direct clients to port 27003.

```sh
build/oms rpc 127.0.0.1:27003 PROMOTE
build/oms rpc 127.0.0.1:27003 GET order1
```

Promotion writes a sidecar next to the backup's WAL and survives restart. If exchange reconciliation is deferred during an outage, run `RECONCILE` after the exchange returns. In asynchronous mode, an acknowledged order may still exist on the exchange while the promoted OMS has no record of it. Retrying the original request restores the order and retrieves the existing exchange receipt.

To restore redundancy, start a new backup on port 27002 using a fresh WAL path. Then restart the promoted node with its existing WAL and the new peer address. Run `SYNC` from another terminal to seed the backup.

```sh
# Start the replacement backup
build/oms node --listen 127.0.0.1:27002 --wal build/demo/replacement.wal \
  --exchange 127.0.0.1:27001 --role backup

# Restart the promoted node with its existing WAL and promotion marker
build/oms node --listen 127.0.0.1:27003 --wal build/demo/backup.wal \
  --exchange 127.0.0.1:27001 --role backup --peer 127.0.0.1:27002 --mode sync

build/oms rpc 127.0.0.1:27003 SYNC
```

## Run a Raft cluster

Raft mode uses a fixed set of three or more members, each with a client endpoint, a peer RPC endpoint, and a separate WAL. An election starts with a pre-vote to check whether a majority is reachable before a node advances its term. The elected leader replicates to each follower independently and commits order intents and execution reports after a majority of members persist them. Followers learn the new commit position on their next append or scheduled heartbeat. The leader's first client command also reconciles known orders with the exchange. The new leader repairs uncommitted suffixes when an old leader rejoins. [Raft paper, Sections 5.2–5.4](https://raft.github.io/raft.pdf) · [etcd Raft reference](https://github.com/etcd-io/raft/blob/main/raft.go)

For a larger cluster, list every other member in each node's `--raft-peers`. A cluster stays available while a majority is up: five members tolerate two failures, seven tolerate three. An even size tolerates no more failures than the next smaller odd size. Each additional member adds replication traffic. Choose the size when you create the cluster, since an existing WAL rejects a different member list, and the list must fit in one 512-byte log record.

The example below uses three members. Start the exchange and the nodes in four terminals. Reuse each member's ID and WAL path when restarting it.

```sh
mkdir -p build/raft-demo

# Terminal 1 — exchange
build/oms exchange --listen 127.0.0.1:27101 --wal build/raft-demo/exchange.wal

# Terminal 2 — alpha
build/oms node --listen 127.0.0.1:27111 --wal build/raft-demo/alpha.wal \
  --exchange 127.0.0.1:27101 --raft-id alpha --raft-listen 127.0.0.1:27211 \
  --raft-peers bravo@127.0.0.1:27212,charlie@127.0.0.1:27213

# Terminal 3 — bravo
build/oms node --listen 127.0.0.1:27112 --wal build/raft-demo/bravo.wal \
  --exchange 127.0.0.1:27101 --raft-id bravo --raft-listen 127.0.0.1:27212 \
  --raft-peers alpha@127.0.0.1:27211,charlie@127.0.0.1:27213

# Terminal 4 — charlie
build/oms node --listen 127.0.0.1:27113 --wal build/raft-demo/charlie.wal \
  --exchange 127.0.0.1:27101 --raft-id charlie --raft-listen 127.0.0.1:27213 \
  --raft-peers alpha@127.0.0.1:27211,bravo@127.0.0.1:27212
```

In a fifth terminal, check the roles.

```sh
for port in 27111 27112 27113; do
  build/oms rpc "127.0.0.1:$port" STATUS
done
```

Raft status uses `OK RAFT <role> <term> <leader_id-or-> <commit_index> <last_log_index>`. Send order commands to the endpoint that reports `LEADER`. A follower returns `ERR NOT_LEADER <leader_id-or->`. A leader that cannot commit an entry or confirm a read quorum in time returns `ERR RAFT_NO_QUORUM`. Retry an uncertain write against the current leader with the original request ID. `GET` uses a fresh heartbeat acknowledgment and reads from the applied committed prefix. `INSPECT <order_id>` shows a node's locally committed state and can lag the leader.

To demonstrate failover, submit an order and stop its leader. Check the remaining roles until one becomes leader in a higher term, then read the original order and submit another. Restart the stopped node with its original command and use `INSPECT` to watch it catch up. `PROMOTE` and `SYNC` apply to the two-node primary-backup modes.

## Venue recovery and risk controls

Enable `--venue-recovery on` on every OMS node in a primary-backup or Raft deployment. Use an exchange instance dedicated to that deployment. On startup or promotion, the primary replays venue activity through a fixed watermark, checks its working orders against the corresponding venue snapshot, and resolves unfinished requests. It can discover an order whose original request and execution reports are missing from its WAL. New submissions wait for recovery. `READY` checks that the venue feed is reachable and current.

The exchange's `VENUE_HEAD` returns the latest durable feed sequence. `VENUE_NEXT <after>` returns the next submission or identified execution report. `OPEN_AT <after> <watermark>` pages through working orders as of the selected watermark. The OMS journals its replay cursor and matches reports by order sequence, venue order ID, and execution ID. With venue recovery enabled, generate simulated fills with `FILL` and ingest them through `RECONCILE` or the refresh before the next submission.

Use `--snapshot-page-size 32` on the nodes to fetch up to 32 working orders per snapshot request. The default is one working order per request. In a Raft deployment with venue recovery, `PROFILE READY` appends `RECOVERY <ran> <replay_ns> <replay_requests> <snapshot_ns> <snapshot_requests> <reconciliation_ns> <reconciliation_requests>` to the readiness reply. A value of zero for `ran` indicates the leader was already recovered and the stage counters are zero. [Controlled recovery study](REPORT.md#controlled-recovery-study)

In a fenced Raft deployment, `--selective-recovery on` lets submissions and `READY <instrument>` reconcile just the requested instrument. `READY` checks global recovery. [Selective recovery protocol and assumptions](experiments/selective/PROTOCOL.md)

For fenced order entry, add `--gateway-session desk` to the exchange and all three Raft nodes in the demo. Use a fresh WAL directory for the fenced demo or reuse WALs from the same session. The simulator records the leader's term and owner and checks both on every submission and cancel at the gateway. A new leader claims the gateway only after it commits an entry in its term. The gateway rejects messages from a superseded owner even if the old leader is still running. This setup assumes trusted processes and models one venue session per exchange instance.

Send a limit order with `SUBMIT <request_id> <order_id> <quantity> <instrument> <BUY|SELL> <price_ticks>`. Set identical risk limits on every member. The defaults are 1,000 units per order, a price band of 1–100,000 ticks, 1,000,000 tick-units of per-order notional, and 2,000 units of reserved exposure per instrument. Override them with `--risk-max-quantity`, `--risk-min-price`, `--risk-max-price`, `--risk-max-notional`, and `--risk-max-exposure`. Reserved exposure is the absolute net filled position plus working buy and sell quantities. A pending cancel continues to reserve its remaining quantity until the execution report arrives.

Add `--risk-max-desk-exposure 10` to **every fenced Raft member** to cap the sum of per-instrument reservations at 10 contracts. This optional cap charges each contract one unit and nets fills only within an instrument. A new order that cannot fit returns `ERR RISK_DESK_EXPOSURE`. Retries use the original ID and consume the original reservation. Treat limit and session configuration as fixed across the deployment. With selective recovery enabled, a new leader can admit an order within the conservative desk reservation before replaying other symbols. If the decision depends on another symbol, it fetches that history first. [Desk admission experiment](REPORT.md#shared-desk-risk-during-recovery)

Use the client port of the elected leader for this example.

```sh
leader=127.0.0.1:27111
build/oms rpc "$leader" READY
build/oms rpc "$leader" SUBMIT r1 order1 10 ES BUY 100
build/oms rpc 127.0.0.1:27101 FILL f1 order1 4
build/oms rpc "$leader" RECONCILE
build/oms rpc "$leader" RISK ES
```

The last response is `OK RISK ES 4 6 0 10`. The OMS holds a net long position of 4 units, 6 working buy units, 0 working sell units, and 10 units of total reserved exposure.

## Tests and benchmark

`make test` runs 22 core integration suites, three selective-recovery fault schedules, shared desk checks, four incident tests and three dashboard API tests. They cover WAL integrity, idempotent retries, primary-backup and Raft failover, quorum reads during a partition, clusters of four to nine members, slow followers, venue-driven recovery, snapshot pagination, stale gateway ownership, and risk limits. The lost-client-reply tests verify that retrying a committed `SUBMIT` or `CANCEL` after failover adds no duplicate exchange operation.

```sh
make benchmark BENCHMARK_ARGS='--include-raft --orders 250 --trials 4 --fault-trials 12 --output build/final_modes_results.json'
```

The archived comparison used three Raft members and ran four matched 250-order trials and 12 recovery trials per mode on one arm64 macOS host. Latency columns show medians of the per-run percentiles. The single-client throughput includes simulator fill generation.

| Mode | p50 latency | p99 latency | Client events/s | Median recovery |
| --- | ---: | ---: | ---: | ---: |
| WAL only | 505.7 µs | 779.7 µs | 1,625 | 6.53 ms |
| Synchronous primary-backup | 901.8 µs | 1,200.7 µs | 1,021 | 3.37 ms |
| Asynchronous primary-backup | 441.3 µs | 773.2 µs | 2,042 | 3.37 ms |
| Raft | 1,308.4 µs | 2,549.7 µs | 773 | 513.56 ms |

The WAL timer includes killing the node, appending a torn record, restarting and checking recovery. The primary-backup timer assumes immediate operator promotion and ends after a fresh submission, before retrying the missing request. The Raft timer includes automatic election, two recovered reads and a fresh submission. Each mode's final order states matched the simulator. The asynchronous baseline required a client retry to recover an acknowledged order in all 12 partition trials. The venue-aware experiment separately verifies reconstruction while the client is offline. [Final four-mode results and methodology](REPORT.md#final-build-comparison) · [Raw four-mode data](experiments/final_modes_results.json)

Run the venue recovery demo and the fixed-arrival-rate Raft benchmark with the command below. `PROFILE SUBMIT ...` appends six nanosecond offsets from the start of server processing. They mark the start and end of the intent commit, venue send and reply, report commit, and completion. The load driver records scheduled arrival and actual dispatch separately so it can report queueing and end-to-end latency. [Venue-aware recovery and load results](REPORT.md#venue-aware-recovery-and-risk-controls) · [Raw results](experiments/venue_evaluation.json)

```sh
python3 experiments/evaluate.py venue-load --orders 250 --rates 100,300,700,1400 \
  --fault-trials 5 --output build/venue_evaluation.json
```

The fenced Raft recovery trials recorded 508.772 ms median time to observe election and 512.674 ms median time to safe trading. The fixed-arrival-rate workload recorded 4.473 ms end-to-end p99 at 300 offered orders/s and 317.495 ms at 1,400 offered orders/s as the queue grew. [Venue-aware results](REPORT.md#venue-aware-recovery-and-risk-controls)

The report also includes the [stalled-follower experiment](REPORT.md#stalled-follower-comparison), [interleaved healthy-follower comparison](REPORT.md#healthy-replication-follow-up), and [commit-announcement experiment](REPORT.md#commit-announcement-coalescing). See the [results index](REPORT.md#experiment-data) for every raw dataset.

## Project scope and layout

The prototype uses a trusted TCP interface and evaluates synthetic orders, loopback networking, and process crashes. Primary-backup failover relies on operator fencing. Raft uses static membership and retains the full WAL history. The fenced gateway and risk settings model one simulated venue session.

| Path | Contents |
| --- | --- |
| [`src/`](src/) | C++ order state machine, WAL, TCP transport, exchange, and replication services |
| [`src/raft.cpp`](src/raft.cpp) | Raft elections, quorum commits, durable term and vote, and log repair |
| [`src/risk.cpp`](src/risk.cpp) | Order limits and per-instrument exposure |
| [`Vagrantfile`](Vagrantfile) | Linux VMs for the tests and for clusters of three to ten nodes |
| [`experiments/evaluate.py`](experiments/evaluate.py) | Integration tests, fault injection, and benchmark driver |
| [`experiments/final_modes_results.json`](experiments/final_modes_results.json) | Final four-mode steady-state and recovery trials |
| [`experiments/venue_evaluation.json`](experiments/venue_evaluation.json) | Time to safe trading and fixed-arrival-rate load |
| [`REPORT.md`](REPORT.md) | System design, experimental method, and results |
| [`DEMO.md`](DEMO.md) | Step-by-step venue, order lifecycle, and Raft failover walkthrough |
| [`Meeting Notes/`](Meeting%20Notes/) | Group project notes and recordings |

## Rebuild specification

Start here if only this README and the original Makefile survive. Work in an empty project directory with those two files. Skip the clone command. The commands and examples above are part of the specification. Links to other files are conveniences for an existing checkout. No external exchange, database, consensus library, or front-end build service is required.

The target is a functionally equivalent implementation. Preserve the executable name, flags, protocols, persistence rules, failure behavior, experiment designs and demo outcomes. Internal class names and visual design may vary. Historical timings, video footage, authorship and Git history require the original artifacts. Generate fresh measurements and label them with the actual build and host.

### Build order and module boundaries

Keep the Makefile unchanged. It compiles seven translation units together with `-Isrc -std=c++20 -Wall -Wextra -Wpedantic -pthread` and emits `build/oms`. Put declarations in matching `.hpp` files under `src/` and use namespace `oms`. Use POSIX sockets, files, locks and threads. Maintain these boundaries so a lower layer can be tested independently.

| Step | Files to create | Exit condition |
| --- | --- | --- |
| 1 | `common.hpp`, `orders.cpp`, `risk.cpp` and headers | Parse, validate, encode and apply the events below. Replay gives identical views and reservations. |
| 2 | `storage.cpp`, `tcp.cpp` and headers | Round-trip records, detect torn and damaged tails, exchange one bounded line over TCP. |
| 3 | `main.cpp`, `services.cpp` and header | Dispatch CLI, run exchange and local OMS, reconcile after restart. |
| 4 | Primary, backup and replication worker in `services.cpp` | Pass both partition scenarios and rejoin with identical log prefixes. |
| 5 | `raft.cpp` and header, integrated into services | Elect and repair a cluster. Execute committed events through the same order book as step 3. |
| 6 | Extend exchange, services and risk logic | Pass fenced, selective and shared-limit recovery tests. |
| 7 | `experiments/` Python modules and `dashboard/` assets below | Run `make test`, `make benchmark` and `make dashboard` using real child processes. |
| 8 | `Vagrantfile`, guides, reports and generated evidence | Reproduce fresh studies and demonstrate both branches of the incident. |

Create all seven source paths before invoking the combined build. During incremental development compile individual units with the same flags and `-c`. Keep runtime state under temporary directories or `build/`. Ignore `/build/`, `__pycache__/`, `*.wal`, `*.wal.promoted` and `.vagrant/` in Git. Keep source, test drivers, final data, charts and documentation under version control.

### Process and wire contract

Accept `--help` and the following forms. Brackets mean optional arguments. Parse each server option as a unique flag/value pair. Reject unknown flags, missing values, duplicate endpoints in the peer list and malformed IDs before serving. The default exchange limit is 1,000 units. A node defaults to primary and synchronous mode. Without a peer it uses only local persistence.

```text
oms exchange --listen IP:port --wal file [--max-quantity n] [--gateway-session id]
oms node --listen IP:port --wal file --exchange IP:port [replication] [recovery]
oms rpc IP:port command [arguments...]

replication = [--role primary|backup] [--peer IP:port] [--mode sync|async]
           or --raft-id id --raft-listen IP:port --raft-peers id@IP:port,id@IP:port,...
recovery    = [--venue-recovery on|off] [--snapshot-page-size 1..32]
              [--gateway-session id] [--selective-recovery on|off] [risk flags above]
```

Use dotted IPv4 and ports 1–65535. IDs match `[A-Za-z0-9_.-]{1,64}`. Reserve `-` for an unknown leader or no vote. Parse unsigned decimal numbers into 64 bits with full consumption and overflow checks. Quantities and prices must be positive. Reject empty tokens. Each TCP connection carries one request and at most one reply, space-separated ASCII with a final LF and up to 16,384 bytes before LF. Loop over partial reads/writes, handle interrupts and suppress SIGPIPE. Use monotonic deadlines, 2 seconds for each server read/write, 400 ms for ordinary internal calls, 90 ms for Raft peers and 30 seconds for CLI RPC. Print the response and exit 0 for `OK` or `OK ...`, 1 otherwise. Print startup errors on stderr. Convert command exceptions to `ERR reason` and upstream transport failures to `ERR UNAVAILABLE`. A dropped response leaves the operation's outcome uncertain.

Serialize client requests at the OMS listener and exchange mutations at the exchange listener. Keep peer handling and outbound replication independent of client calls. Never hold the Raft state lock during a network round trip. Treat storage failures as fatal to the affected writer. Tests use loopback on trusted hosts. There is no authentication layer.

### Durable events and order state

Use canonical comma-separated ASCII payloads without a newline inside the WAL. Render a report on the wire with spaces when a command calls for individual fields.

```text
S,request,order,quantity[,instrument,BUY|SELL,price_ticks]
C,request,order
F,request,order,increment
R,order,sequence,state,cumulative_filled[,venue_order,execution_id]
W,global_venue_cursor
```

Maintain maps by order ID and request ID, a set of used execution IDs, and a global cursor initially zero. Each OMS order owns the immutable submission, optional cancel request ID, and an ordered vector of reports. `F` belongs only to the simulator. Separate validation from mutation. Check a proposed event before persistence, then apply it once after the required durability barrier. Replay without sending network commands. A later reconciliation pass resolves uncertainty.

| Input | Validation and effect |
| --- | --- |
| New S | Unique request and order. Initially `PENDING_NEW` with zero filled and sequence zero. |
| New C | Known, nonterminal order with no cancel intent. Retain remaining exposure. Show `PENDING_CANCEL` once a first report exists and until terminal. |
| First R | Sequence 1, cumulative zero, `OPEN` or `REJECTED` only. |
| Later R | Next sequence. `PARTIAL` strictly increases cumulative fills below quantity. `FILLED` reaches quantity. `CANCELLED` preserves cumulative fills. No transition out of a terminal state. |
| Duplicate R | Compare order, sequence, state and cumulative value. If both reports carry venue IDs compare both IDs too. An exact match has no effect. Return `REPORT_CONFLICT` on disagreement, `REPORT_GAP` on a skipped sequence, `BAD_SEQUENCE` on zero. |
| Identified R | Positive execution ID unique across new reports and stable venue order ID across identified reports for an order. |
| W | Advance strictly. Persist only after every event through that position has been processed. |

An identical submit/cancel retry reconciles the existing order and returns its current view. Reject changed payloads with `REQUEST_CONFLICT`, new submissions reusing an order with `ORDER_CONFLICT`, missing orders with `UNKNOWN_ORDER`, repeated distinct cancels with `CANCEL_PENDING` and invalid transitions with `INVALID_TRANSITION` or `ORDER_TERMINAL`. Do the retry lookup before charging new risk. The exchange returns the original receipt for an identical request even after later fills.

### Journal format and recovery

Open each WAL exclusively with a nonblocking exclusive file lock, create with mode 0600, and sync the parent directory on creation. Append one complete frame and `fsync` before acknowledging durability. Use little-endian unsigned 32-bit fields and standard reflected CRC-32 (polynomial `0xedb88320`, initial and final XOR `0xffffffff`, compatible with Python `zlib.crc32`).

| Offset | OMS2 field |
| ---: | --- |
| 0 | Four literal bytes `OMS2` |
| 4 | Payload length, 1–512 bytes |
| 8 | CRC-32 of payload |
| 12 | CRC-32 of bytes 0 through 11 |
| 16 | Canonical payload bytes |

Replay sequentially. Validate magic, then header CRC before trusting length, bounds, payload CRC and event semantics. Truncate an incomplete trailing header or short payload after a verified OMS2 header back to the last valid offset. Reject complete corrupt frames without truncating them. Legacy `OMS1` has a 12-byte header with no header CRC. Replay complete valid records, refuse an ambiguous short legacy payload. Append new records in OMS2 format. A test can generate a frame with `h = struct.pack("<4sII", b"OMS2", len(p), zlib.crc32(p))` followed by `h + struct.pack("<I", zlib.crc32(h)) + p`.

For prefix matching, initialize the empty prefix digest at `14695981039346656037`. For every payload byte followed by one separator byte `0xff` per record, update `d = ((d XOR byte) * 1099511628211) mod 2^64`. Store each resulting prefix digest alongside its one-based entry. Compute over payloads only.

### Venue simulator and ordinary reconciliation

The simulator has a distinct WAL and rebuilds its own receipt map, orders, report histories, global feed and per-instrument position index on startup. For a new submission journal S with an extra final `,A` if quantity is within the exchange limit, otherwise `,J`. Replay that stored decision even when the configured limit changes. Publish S and then an OPEN or REJECTED report. Journal successful C and F requests directly. A fill must fit the remaining amount or fail with `BAD_FILL`. A cancel racing an already terminal order records a receipt without another terminal report. Neither retry nor restart may create an additional feed event.

Number feed positions from one. Assign `venue-<submission position>` and use each report's global position as its execution ID. Publish only S and R. Index both by instrument, including terminal reports. Preserve the request-to-original-report mapping. Exchange `SUBMIT` and `FILL` return `OK R order sequence state cumulative`, fenced submissions append venue order and execution ID, and `CANCEL` returns `OK`. `DROP_NEXT` discards the selected successful reply after persistence by closing the connection. The following queries supplement the command table above.

| Request | Response |
| --- | --- |
| Exchange `STATUS` | `OK EXCHANGE order_count request_count` including unique fill and cancel requests |
| Non-Raft OMS `STATUS` | `OK PRIMARY local_records confirmed_records` or `OK BACKUP local_records 0` |
| `NEXT order after [IDENTIFIED]` | Next per-order report as `OK R ...` with optional identifiers, or `OK NONE`. Reject a cursor ahead of the history. |
| `VENUE_HEAD` and `VENUE_NEXT after` | `OK head` and `OK position comma_event` respectively. At the end return `OK NONE` for NEXT. |
| `OPEN_AT after through` | `OK submission_position comma_S comma_R` for the next working order at the fixed watermark or `OK NONE` |
| `OPEN_PAGE after through limit` | `OK` plus zero to limit such triples ordered by submission position. Pick the last report at or before the watermark. Skip terminal orders. |
| `INSTRUMENT_CUT symbol after` | `OK head count` with the count of that symbol's feed entries in `(after,head]` |
| `INSTRUMENT_EVENTS symbol after through` | `OK` followed by up to 32 alternating global positions and comma events for this symbol in `(after,through]` |

For a fresh client submission, persist S, send SUBMIT, verify and persist the report, then return the order view. For cancellation, persist C, ensure the submission exists, send CANCEL if still live and drain NEXT. For recovery, resend a submission lacking its first report, drain sequential reports until terminal or NONE, then retry an outstanding cancel and drain again. Always reuse original IDs. A command-specific failure in a bulk scan must leave unrelated orders recoverable. Use the bounded summary format above. Stop on a transport outage. In venue recovery mode reject direct REPORT with `ERR USE_VENUE_REPORT_STREAM`.

### Replication implementation

**Primary-backup.** The backup answers `HEAD` with `OK index digest`. Send `APPEND first preceding_digest payload1 ... payloadN` with 1–32 records. Verify the preceding prefix, reject gaps and divergence, compare overlaps byte for byte, persist only missing events, and reply with the ending index and digest. On an uncertain reply discard the cached cursor. Query HEAD and verify it against the local prefix before resuming. Explicit SYNC always queries HEAD, even if already caught up, and returns `OK confirmed_index`. A synchronous primary flushes the intent before the exchange call and the resulting reports before success. An asynchronous worker retries in the background with a 50 ms pause between passes. Local success can precede replication. For promotion create and sync `<wal>.promoted` and its parent, remember the role across restarts and attempt reconciliation. A replacement backup can start empty.

**Raft persistence.** Keep index 0 as a synthetic term-0 sentinel. Use the same frame format with these payloads, replaying logical log edits in sequence. Physical WAL record count differs from logical Raft index.

```text
M,self,peer1,peer2,...     first record, peers sorted by ID, maximum 512 bytes
T,term,voted_for_or_-    durable term and vote
A,term,event             append an OMS event or N for a no-op
X,last_retained_index    truncate only an uncommitted suffix
C,commit_index           monotonically advance commit position
```

Require the same membership header on restart. Bind a dedicated peer listener. A cluster needs at least two other distinct IDs and addresses per node. Reject mixed primary-backup and Raft flags. Keep a follower/candidate/leader role, term, vote, leader hint, logical log, commit and applied indices, and per-peer next, matched and read-generation counters. Apply committed entries exactly once in order to the local book, skipping N. Do not send venue requests while replaying a follower.

1. Randomize election deadlines uniformly over 300–550 ms. Start a parallel `RAFT_PRE_VOTE proposed_term candidate last_index last_term` before incrementing the term. Respect recent leader contact. Pre-votes never consume a vote. On majority, persist the new term and self-vote, then send `RAFT_VOTE` with the same fields. Compare log freshness by (last term, last index). Reply `OK term 0|1`. Persist a granted vote before replying. Invalidate stale campaign results, step down on a higher term, and never vote twice in one term.
2. On election append N in the new term. Replicate independently to each follower, at most one outstanding append per peer. Send a heartbeat every 45 ms or wake on new work. Use `RAFT_APPEND term leader prev_index prev_term leader_commit [term#event ...]` with up to 32 entries, each event at most 384 bytes. A heartbeat carries zero entries.
3. Followers reject stale terms or an unmatched preceding entry with `OK term 0 hint`. Hint is the next index after a short log or the start of a conflicting term. Back up the sender's next index and retry. Validate matching payloads, replace only conflicting uncommitted suffixes, sync new entries, and advance commit through at most the last matched index. Return `OK term 1 matched_index`.
4. Advance leader commit to the largest current-term index stored by a majority counting self. This also commits earlier terms. Advertise advances on the next append or heartbeat. Ignore obsolete replies. Wait up to 1,500 ms for a committed proposal or read quorum. Return `ERR RAFT_NO_QUORUM` on timeout. An uncertain proposal can remain in the log. Resolve it before validating the next request.
5. Commit each intent before venue transmission and each report before success. Require a committed current-term entry and a fresh majority for GET. Tag outgoing heartbeats with a locally tracked generation so an earlier response cannot confirm a later read. Do not grow the log for reads. Confirm leadership for identical retries too. `INSPECT` reads local applied state. `RAFT_STATS` returns `OK RAFT_STATS attempts empty_attempts` for this process.


### Recovery and admission algorithm

Keep gateway session and limits identical across restarts and members. A gateway session implies venue recovery and requires Raft on the OMS side. Selective mode requires that session. Restrict trading to a single deployment per exchange session. Ordinary WAL and primary-backup modes can recover a venue feed without gateway fencing.

**Fencing.** The exchange WAL starts with `V,session` in fenced mode. Reject inconsistent configuration on restart. After committing in its term the leader sends `GATEWAY_CLAIM session term member`. Accept a higher positive term by persisting `G,term,member`, or acknowledge the same owner and term idempotently. Return `OK`. Require `FENCED session term member SUBMIT ...` or the equivalent CANCEL. Reject lower terms and conflicting owners with `ERR STALE_GATEWAY`, mismatched sessions with `ERR GATEWAY_SESSION_MISMATCH` and bare writes with `ERR GATEWAY_REQUIRED`. FILL is a simulator operation and remains available during an outage. Leadership alone does not transfer session ownership.

**Global recovery.** On primary startup, promotion or the first unscoped operation in a new leader term, do the following. Check leadership before venue calls. Retry failed recovery on subsequent attempts.

1. Flush required replication and claim the session where configured. Capture VENUE_HEAD once. Fetch consecutive events from the persisted cursor through that head. Require matching existing submissions and execution IDs equal to report positions. Persist missing events, then W. Reprocessing a partially applied range must be harmless.
2. Verify the working snapshot at that same head. Start after zero, advance by submission position, and stop on an empty or short page. Match the complete submission, latest report, nonterminal state and total working count. Reject gaps, contradictory records or missing working orders.
3. Reconcile unresolved intents and histories. Require a clean pass when venue recovery is enabled. Hold new global admissions while recovery is pending. A blocked venue during recovery yields `ERR RECOVERY_PENDING`. Refresh the feed before each global submission. Unqualified READY also rechecks the claim and feed before `OK READY`.
4. Instrument `PROFILE READY` with suffix `RECOVERY ran replay_ns replay_calls snapshot_ns snapshot_calls reconciliation_ns reconciliation_calls`. A previously recovered leader reports zero stage counters. The outer timer also includes quorum, transport and final refresh. `PROFILE SUBMIT` uses `TRACE` before the six offsets described above.

**Selective recovery.** On SUBMIT, `READY symbol` or `RISK symbol`, refresh only the requested symbol first. On term change claim ownership and clear all volatile verification cursors. Start at the greater of the symbol's verified cursor and the durable global W. Capture a fixed instrument cut and event count. Read indexed pages in strictly increasing global order through the cut, validating page length, symbol and event identity. Include terminal orders. An empty working snapshot alone cannot distinguish a filled buy from a canceled one. Commit missing events through Raft, resolve unseen submission and pending cancel outcomes with the original IDs, then cache the verified cut for this term only. Never advance W for a subset. Reply `OK READY symbol` for scoped readiness. A later global pass must tolerate those same reports.

**Risk calculation.** In fenced mode check extended order fields, quantity, price band, quantity ≤ max notional divided by price, and current reservation plus proposed quantity ≤ per-symbol limit. Use checked integer arithmetic. Return `ERR RISK_REQUIRES_INSTRUMENT_SIDE_PRICE`, `ERR RISK_QUANTITY`, `ERR RISK_PRICE`, `ERR RISK_NOTIONAL` or `ERR RISK_EXPOSURE` before recording an invalid order. For each symbol compute:

```text
net     = sum(buy fills) - sum(sell fills)
buys    = sum(quantity - filled for each nonterminal buy)
sells   = sum(quantity - filled for each nonterminal sell)
upper   = abs(net) + buys + sells
opposite = sells if net >= 0 else buys
lower   = max(0, abs(net) - opposite)
reply   = OK RISK symbol net buys sells upper
```

A fill moves at most the filled amount from working to absolute position, so upper cannot rise from delayed fills. An unseen offsetting fill can reduce the position by at most the opposing working quantity. Count pending new and pending cancel intents. Treat a refreshed symbol's reservation as fixed for this decision. With the desk cap enabled, subtract the proposed quantity and all fixed reservations and remaining lower bounds from the cap. Reject immediately if any subtraction would underflow. For uncertain symbols in sorted order, compare the sum of remaining upper-minus-lower differences with spare capacity. If it fits, admit. Otherwise refresh the next symbol, require its observed reservation within its bounds, subtract the additional amount above its lower bound, and repeat. Saturate suffix sums at the cap. Reject insufficient capacity with `ERR RISK_DESK_EXPOSURE`. Commit the intent before sending so a second crash preserves the reservation.

### Dashboard and incident controller

Build the dashboard in Python's standard library with a threaded HTTP server and plain HTML, CSS and JavaScript. Bind only `127.0.0.1:8421`. Both modes share one exclusive lab slot. Each run uses temporary WALs, a real simulator, three real Raft nodes with session fencing and TCP proxies observing venue calls. Poll for conditions with deadlines. Never synthesize election or fill outcomes in the browser.

| Path | Responsibility |
| --- | --- |
| `experiments/incident.py` | Own the lab, observe actual RPCs with monotonic timestamps, enforce the phase graph, collect attempts and verify final evidence. |
| `experiments/incident_sessions.py` | Track active session, serialize actions on a worker, keep ordered events under a lock, reconnect clients and release children and temporary files on close or failed startup. |
| `experiments/incident_recording.py` | Validate versioned data and permitted transitions, capture build identity, derive and compare outcome assertions. |
| `experiments/dashboard.py` | Serve static assets, incident routes and streamed one-click results. Require JSON and matching local Origin for POST. |
| `dashboard/guided.html`, `guided.css`, `guided.js` | Serve at `/`. Show trader knowledge alongside exchange evidence, cluster roles, available actions, timing and a selectable incident timeline. Explain why an action is possible and let users return to live state. |
| `dashboard/recording.js` | Validate and display a downloaded JSON timeline offline, compare the original and a fresh run, and show the first divergence. Render imported text without executing it. |
| `dashboard/index.html` | Serve at `/demo`. One button POSTs `{}` to `/run`. Consume newline-delimited JSON events with titles and evidence, display nodes, order, risk and recovery milestones. |

**Guided path and acceptance transcript.** Observe an initial leader and `OK READY`. Use the following action names and phases. The first submission attempt reaches the exchange even though the trader sees an error.

```text
ready           submit_with_lost_ack        -> ack_lost
  Exchange      DROP_NEXT SUBMIT             -> OK
  Leader        SUBMIT s1 trade 10 ES BUY 100 -> ERR UNAVAILABLE
  Exchange      GET trade                    -> OK trade OPEN 0 10 1
ack_lost        stop_original_leader        -> leader_stopped
  Kill the original OMS process and wait for it to exit.
leader_stopped  fill_four                   -> filled_at_venue
  Exchange      FILL f1 trade 4              -> OK R trade 2 PARTIAL 4
filled_at_venue recover                     -> recovered
  Replacement   READY                        -> OK READY
  Both          GET trade                    -> OK trade PARTIAL 4 10 2
  Replacement   RISK ES                      -> OK RISK ES 4 6 0 10
  Exchange      STATUS                       -> OK EXCHANGE 1 2
  Exchange      VENUE_HEAD                   -> OK 3
```

Allow `retry_original_submission` with `{"reconnect":false}` in either stopped or filled phase. It targets the dead endpoint, records connection failure and leaves phase unchanged. With `{"reconnect":true}` only after the fill, discover the new leader and resend the original submission as its first business command, then READY. The direct recover path sends no retry. Verify a different leader in a higher term, its successful claim before the first reply, and exactly the following feed on either path.

```text
OK 1 S,s1,trade,10,ES,BUY,100
OK 2 R,trade,1,OPEN,0,venue-1,2
OK 3 R,trade,2,PARTIAL,4,venue-1,3
```

**HTTP API.** Prefix these routes with `/api/incidents`. Responses are JSON. Return 400 for malformed input, 403 for disallowed POST origins or types, 404 for unknown sessions, and 409 for busy sessions, unavailable actions or conflicting action IDs.

| Method and suffix | Contract |
| --- | --- |
| GET collection | Return `{"active_id":id_or_null}`. On browser refresh discover and reconnect to that lab. |
| POST collection with `{}` | Start an incident, return 201 and a snapshot. |
| GET `/{id}?after=n` | Return `id, phase, allowed_actions, events, replay`. Include events strictly after nonnegative sequence n, default 0. |
| POST `/{id}/actions` | Accept `{"id":"a1","action":"submit_with_lost_ack","args":{}}`. IDs are 1–128 characters. Same ID and arguments retrieve existing status. Return 202 while running, 200 after completion. |
| POST `/{id}/close` with `{}` | Queue teardown and return 202, or 200 once closed. Allow another lab after cleanup. |
| GET `/{id}/recording` or `/{id}/source` | Export the present recording or the supplied original for a rerun. |
| POST `/rerun` | Validate a complete recording up to 2 MiB, start a new isolated lab and return 201. |

Use one-based event sequence numbers. Include `elapsed_ns, source, type, action_id, evidence` with each sequence. Preserve the observed member, term, command, response or transport outcome as relevant. Version 1 exports `version, scenario, incident_id, parameters, build, status, actions, events, assertions, replay`. Scenario is `lost-acknowledgment`. Use parameters `{"order_id":"trade","request_id":"s1","fill_id":"f1","instrument":"ES","side":"BUY","quantity":10,"price":100,"fill_quantity":4}`. Build metadata includes binary SHA-256 and, when available, checkout revision and modified flag. Support partial, failed and complete exports.

Each recorded action contains `id, action, args, trigger, status`. In sequence use `ready_confirmed`, `submit_unavailable_and_venue_open`, `original_leader_stopped` and `venue_partial_before_replacement_command` as triggers. Rerun only validated successful actions when their triggers are observed. Never execute imported commands or depend on recorded timing. Compare `lost_reply, higher_term_replacement, gateway_takeover, ready, oms_order, venue_order, risk, durable_submissions, durable_fills`. Report passed or the first failed assertion with expected and observed values. Different leader names and timings are valid.


### Test plan for a clean rebuild

Implement `experiments/evaluate.py` with `argparse`, `subprocess`, `socket`, `tempfile`, threads and monotonic clocks. Expose reusable helpers for a temporary lab, free port allocation, starting and killing named children, RPCs, leader discovery, commit polling, proxy links and cleanup in a finally block. Reuse a child's WAL and assigned ports when restarting it. Give each directed link a controllable proxy that can forward, cut, delay, pause after receiving a response, drop that response, or hold a connection past the deadline. Assert observed state before advancing a fault schedule. Fail the process on an unexpected reply, timeout, leaked child or violated invariant.

The Makefile runs `python3 experiments/evaluate.py test --binary build/oms` followed by four Python modules. Implement these 22 core cases. Numbering defines the intended coverage.

| Cases | Exercise and assert |
| --- | --- |
| 1–3 | (1) Restart exchange and OMS after lost submit and cancel replies. Check duplicate and out-of-order reports and corrupt payload rejection. (2) Flip an OMS2 header byte, cut a valid tail, replay OMS1, reject ambiguous legacy tails. (3) Put a conflicting order before another recoverable order. Startup and bulk scans continue past it. |
| 4–8 | (4) Lose an APPEND reply, verify overlap and divergence handling, stop backup, require SYNC failure, seed an empty replacement. (5) Restore an async link and catch up. (6) Restart both nodes with partial, canceled and rejected orders. (7–8) Partition then promote in sync and async modes. Verify venue absence for sync, acknowledged order missing locally for async, identical retry and equal WALs after replacement. |
| 9–12 | (9) Restart after voting, reject a second candidate in the same term. (10) Kill leader after an accepted order and a second lost reply, elect, recover both and rejoin. (11) Drop successful client SUBMIT and CANCEL replies separately, crash, retry with unchanged committed index after recovery and no duplicate effect. (12) Idle heartbeats publish the final commit. |
| 13–15 | (13) Isolate leader. Fail GET and SUBMIT, admit on majority, heal conflicting suffix, restart all. (14) Isolate and rejoin one follower without changing term. (15) Stall one follower beyond 90 ms and commit via the other. |
| 16–18 | (16) In 4, 5 and 7 nodes kill the leader, recover it, then stop followers down to a majority and verify success. Remove one more, fail reads and writes, verify venue absence, restore quorum and retry. (17) Split five into old leader plus one versus three. Only the three progress. Heal and compare local views. (18) Blackhole three of nine and kill the leader. The remaining five must elect, write and read earlier state. |
| 19–22 | (19) Partition async replication, lose the exchange reply, kill the primary, fill four of ten, promote with venue unavailable, then restore venue and recover without client retry. (20) Compare OPEN_AT and paginated snapshots at historical watermarks. (21) Restart the gateway, reject stale owners and verify risk limits including pending cancellation. (22) Run the fenced Raft incident with offline fill and verify readiness and exposure. |

Add these modules under `experiments/`. Run them with `python3 -m experiments.<module>` from the root.

- `selective/harness.py` provides an independent venue proxy and oracle. Record node calls separately from test actions. Reconstruct accepted orders, receipts, net position and remaining quantity in venue order. Check each admission at acceptance, before dropping any reply. Compare final exchange and OMS views.
- `selective.integration` tests two histories under a 200-unit limit. Submit 100 ES and 150 NQ, lose the NQ acknowledgment and either cancel with a lost reply or fill NQ in full during the outage. Restart the exchange, inject 34 single ES fills, pause the second ES replay page, verify 30 fills committed on a survivor, fill one more, restart the original node and kill the replacement. Under the next leader an NQ buy of 100 fits only after cancellation, while 50 fits after the full fill. Decide without replaying ES, reject displaced writes, add one ES fill and verify 36 filled after global recovery. Third schedule captures an NQ cut with 150 working buys, fills them before a 50-unit sell is sent, then verifies exposure 200 and rejects one extra unit.
- `selective.desk` tests a four-unit ES buy and a second four-unit buy whose cancel reply disappears. Either cancel the second or fill it just before cancel. At cap 10, two NQ units always fit and three require resolving ES. At cap 12 both fit. Lose an admitted two-unit reply in the filled case, kill a second leader, recover quorum, reject another YM unit and verify the same NQ ID has one effect. Test lower-bound rejection, an unseen offsetting sell, and ES and YM each with two long and two working sells that fill offline. Two successive five-unit NQ buys should refresh ES then YM respectively.
- `incident_test` covers both incident branches, abort/restart and failed-startup cleanup. `dashboard_test` exercises HTTP reconnect, invalid transitions, duplicate action IDs, conflicting actions, close after failure, export and replay across server restart, both branches and assertion mismatch. Also open both browser pages and check reload, timeline selection, JSON download/import and rerun by hand.

### Experiments and output files

Write fresh JSON under `build/` using the commands below and above. Preserve per-trial observations, configuration, host, seed where applicable, build identifier when available, failures and summary statistics. Use monotonic nanoseconds for elapsed times. Keep units explicit. Benchmark percentiles are sorted sample at one-based rank `ceil(n*p/100)`. Report medians of per-run percentiles, not pooled percentiles. Do not hard-code measured timings into acceptance tests.

**Baseline driver.** Support `test`, `benchmark`, `raft-slow-follower`, `raft-commit`, `venue-load` and `raft-failover-load`. Default to `--binary build/oms --orders 500 --trials 3 --fault-trials 1`. Rotate mode order within each zero-based round, reseeding Python Random with 421 + round for each mode. Submit `o0` onward. Every index divisible by 13 uses 1,001 units to force rejection, others draw 8–100 uniformly. Draw full fill, cancel, or half fill then cancel for each index. Deliver simulator fills through REPORT. Time SUBMIT, CANCEL and REPORT serially. Count only those operations and include simulator time in elapsed throughput. Check every final order after catch-up. Output `steady_trials, steady_medians, change_from_wal_only_percent, fault_trials, fault_summary` keyed by `wal_only, sync, async` and optional `raft`. Include `p50_us, p99_us, client_events_per_second, orders_matching_venue` and recovery milliseconds and pre-retry loss counts. Use the recovery boundaries described in the benchmark section above.

**Distributed experiments.** Run three Raft nodes unless testing membership. Save all trials, including matched block IDs. Retain expired deadlines and distinguish failures from successes.

| Driver | Workload and measurements |
| --- | --- |
| `raft-slow-follower` and `raft-commit` | Stall a follower for 250 ms over three 25-order trials. Compare against a sequential implementation only if available. For commit announcements alternate four pairs of 250 orders using `--baseline-binary PATH` with immediate announcements and the current build. Difference RAFT_STATS counters before and after and divide by order count. |
| `venue-load` | Five trials each of async promotion and fenced Raft recovery, measuring crash, observed election, venue restoration and READY as applicable. Independently schedule 250 submissions at each of 100, 300, 700 and 1,400 orders/s with 32 workers. Track queue peak, scheduled arrival, enqueue, dispatch, reply and server TRACE offsets. |
| `raft-failover-load` | Cross 25/250 seeded orders with 200/1,400 events per second. Ten crashes per cell. Each phase has 190 submissions, five fills and five cancels. Kill after scheduling phase one, count working orders, fill five during outage. Record election, READY and first new probe. Audit risk and venue state before draining queued phase two. Retry uncertain IDs and check all receipts again. |
| `recovery_study.py` | Ten shuffled blocks crossing 25/250 working orders, 0/100 offline fills and 1/32 snapshot rows. Seed 250 orders of 20. Fill the last 225 by 20 or one, catch up all replicas, crash, distribute outage fills over the first 25. Collect PROFILE READY stage times and request counts, compare all 250 orders, risk, stale writes and retries. |
| `partition_study.py` | Twelve paired blocks. Cut the leader from peers but leave its venue path live. Fill four of ten. Keep majority venue links open or close until at least 300 ms after election. Check blocked READY and SUBMIT, claim, stale writes, new order, retry and convergence after healing. Measure from partition, election, restoration and healing separately. |
| `selective.study` | Ten paired randomized blocks crossing global/selective, 0/2.5 ms added per venue call and ES-only/NQ-only/split outage fills. Seed 30 alternating buy/sell orders of 20 per symbol, 48 offline unit fills, then 16 more every 8 ms after election. Offer three one-unit buys per symbol 20 ms apart, first symbol at election and second 5 ms later. Balance priority. Measure venue admission from election, 250 ms deadline from offer, full READY after all six replies, venue calls and oracle checks. Expect 120 trials and 720 new admissions. |
| `selective.desk` with blocks | Per cap use seed 421 and three shuffled blocks crossing two cancel outcomes, two probe sizes, 0/4 offline base fills and three policies with 1 ms venue delay. Global reconciles all, indexed-all calls READY ES before NQ, targeted submits NQ directly. Time from replacement discovery to decision including any preparation call. Record safety, acceptance, calls and explicit ES cuts. Across caps expect 144 decisions, 42 admissions and six denials per policy. |

**Bounded model.** Implement `experiments/selective/model.py` as breadth-first exploration with immutable states, predecessor traces and replay. Begin in live epoch 1 owning the gateway with two delayed committed two-unit buys, ES and NQ, initially absent at the venue. Cap NQ at three. Track epoch up to three, alive flag, owner, delayed-send bits, each order's history (absent, open, partial, filled, canceled, partial then canceled), captured histories, verified bits and a new two-unit NQ intent, queued send epoch, accepted and acknowledged flags. Enumerate crash clearing cuts, election, claim, old delivery, one-unit partial, full fill, cancel, capture, verify, retry absent historical ID, commit if verified NQ reservation permits, send, delivery, lost reply and eventual receipt. Only live replacement owners can capture, verify or issue new sends. Retain committed intents across crashes. Reject displaced sends, duplicate effects and excess exposure. Generate counterexamples for working-only estimates, skipping pending reservations, disabling fencing and duplicating retries. The original safe abstraction visited 24,404 states and 104,344 transitions. Different state encodings can change those counts.

```sh
make benchmark BENCHMARK_ARGS='--orders 500 --trials 3 --fault-trials 15 --output build/report_results.json'
python3 experiments/evaluate.py raft-slow-follower --orders 25 --trials 3 --output build/slow.json
python3 experiments/evaluate.py raft-failover-load --orders 200 --working-orders 25,250 --rates 200,1400 --trials 10 --output build/raft_failover_load_results.json
python3 experiments/recovery_study.py --blocks 10 --seed 42105 --output build/recovery_study_results.json
python3 experiments/partition_study.py --blocks 12 --outage-ms 300 --seed 42106 --output build/partition_study_results.json
python3 -m experiments.selective.model --output build/model_results.json
python3 -m experiments.selective.study --blocks 10 --seed 42107 --output build/study_results.json
python3 -m experiments.selective.desk --blocks 3 --desk-limit 10 --output build/desk_results.json
python3 -m experiments.selective.desk --blocks 3 --desk-limit 12 --output build/desk_room_results.json
python3 experiments/plot_recovery_study.py build/recovery_study_results.json --chart build/recovery_study.png
python3 experiments/plot_partition_study.py build/partition_study_results.json build/partition_study.png
python3 -m experiments.selective.analyze build/study_results.json --chart build/study.png
```

Implement the three analysis scripts above. Use Matplotlib for charts. Plot recovery stage means, partition milestones and selective time savings. For controlled recovery and selective comparisons use mean within-block differences and 95% percentile intervals from 10,000 bootstrap resamples of whole blocks. Keep first admission and global readiness separate. Plot failover-load medians and ranges by rate and book size. Record which binaries each comparison used. Never infer a historical speedup from one executable.

### Deployment and completion checks

Recreate the VM option above with a Ruby `Vagrantfile`. Use `OMS_BOX` default `bento/ubuntu-24.04`, VirtualBox or Parallels, two CPUs and `OMS_MEMORY` default 1536 MB. Make `test` primary, other VMs opt-in. Rsync to `/vagrant` excluding Git metadata, host builds and .DS_Store. Install build-essential and python3, compile as vagrant, and provision `oms.service` after network-online with restart on failure after one second. Store WALs on each VM's local disk under `/home/vagrant/data`. Use exchange `192.168.56.10:27101`, consecutive member IPs from .11 with client port 27111 and peer port 27211. Configure session `desk` and list every other member as a peer.

Finish by running the following checks from a fresh build directory.

- Build with `make` and run `make test`. Confirm child cleanup and restart from real WALs. Test on a new directory as well as an existing one.
- Run `make dashboard`, complete both guided paths, and compare the transcript above. Run the one-click path independently. Verify an exported recording on a fresh server.
- Run a small four-mode smoke benchmark, then the study commands. Save reviewed datasets and figures under `experiments/` and its `selective/` subdirectory. Verify no failed or incomplete runs have been summarized as passing.
- Write `REPORT.md` with the design, fault model, measured results, timer definitions, study limitations and reproduction commands. Write `DEMO.md` with the live transcript and terminal commands, `experiments/selective/PROTOCOL.md` with the reservation argument and counterexamples, `dashboard/IMPLEMENTATION_PLAN.md` with milestones and acceptance tests, and `VAGRANT.zh.md` with Chinese VM setup instructions. Keep any original team records and submission videos separate from regenerated results.

### Executable acceptance check

After `make`, start `make dashboard` and leave the lab idle. Run this from a second terminal with Python assertions enabled. It uses only the public HTTP interface and the standard library. It creates and closes its own incidents. Both paths must produce the same durable effects.

```sh
python3 - <<'PY'
import json
import time
from urllib.request import Request, urlopen

origin = "http://127.0.0.1:8421"
def call(path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = Request(origin + "/api/incidents" + path, data=data,
                      headers={"Content-Type": "application/json", "Origin": origin})
    with urlopen(request, timeout=10) as response:
        return json.load(response)

def wait_for(read, key, expected):
    deadline = time.monotonic() + 20
    while True:
        result = read()
        if result[key] == expected:
            return result
        if result[key] == "failed" or time.monotonic() > deadline:
            raise RuntimeError(result)
        time.sleep(0.1)

for retry in (False, True):
    path = "/" + call("", {})["id"]
    try:
        wait_for(lambda: call(path), "phase", "ready")
        steps = [("submit_with_lost_ack", {}), ("stop_original_leader", {})]
        if retry:
            steps.append(("retry_original_submission", {"reconnect": False}))
        steps.append(("fill_four", {}))
        steps.append(("retry_original_submission", {"reconnect": True}) if retry else ("recover", {}))
        for i, (name, args) in enumerate(steps):
            action = {"id": str(i), "action": name, "args": args}
            wait_for(lambda: call(path + "/actions", action), "status", "succeeded")
        recording = call(path + "/recording")
        assert recording["status"] == "complete"
        checks = recording["assertions"]
        assert all(checks[k] for k in ("lost_reply", "higher_term_replacement", "gateway_takeover"))
        assert checks["ready"] == "OK READY"
        assert checks["venue_order"] == checks["oms_order"] == "OK trade PARTIAL 4 10 2"
        assert checks["risk"] == "OK RISK ES 4 6 0 10"
        assert checks["durable_submissions"] == checks["durable_fills"] == 1
        print("PASS", "same-ID retry" if retry else "recovery without retry")
    finally:
        call(path + "/close", {})
        wait_for(lambda: call(path), "phase", "closed")
PY
```
