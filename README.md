# Fault-Tolerant Order Management System

IE 421 Group 05 built a C++20 order management system (OMS) that processes submissions, cancellations, and execution reports over TCP. It uses a write-ahead log (WAL) to recover after a crash. It supports synchronous and asynchronous primary-backup replication and Raft consensus across three or more nodes. A simulated exchange and synthetic workloads let you run the full system on one machine.

## Quick start

You need a C++20 compiler and Make. The supplied build targets macOS and Linux. The integration tests and benchmark also use Python 3.9 or later and require local TCP sockets.

```sh
git clone https://github.com/tracira/IE421-Group-05.git
cd IE421-Group-05
make
make test
```

The executable is `build/oms`. Run `build/oms --help` for process and client options.

For a live walkthrough covering risk checks, a lost acknowledgment, automatic failover, and stale-writer fencing, follow the [demo and presentation guide](DEMO.md). The [technical report](REPORT.md) includes the system design, benchmark methodology, and results.

## Get started with any cluster size

A Raft cluster needs at least three members. The OMS has no separate size setting: a cluster is each node plus the members listed in its `--raft-peers`. It stays available while more than half of its members are up.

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

Send a limit order with `SUBMIT <request_id> <order_id> <quantity> <instrument> <BUY|SELL> <price_ticks>`. Set identical risk limits on all three nodes. The defaults are 1,000 units per order, a price band of 1–100,000 ticks, 1,000,000 tick-units of per-order notional, and 2,000 units of reserved exposure per instrument. Override them with `--risk-max-quantity`, `--risk-min-price`, `--risk-max-price`, `--risk-max-notional`, and `--risk-max-exposure`. Reserved exposure is the absolute net filled position plus working buy and sell quantities. A pending cancel continues to reserve its remaining quantity until the execution report arrives.

Add `--risk-max-desk-exposure 10` to **all three fenced Raft nodes** to cap the sum of per-instrument reservations at 10 contracts. This optional cap charges each contract one unit and nets fills only within an instrument. A new order that cannot fit returns `ERR RISK_DESK_EXPOSURE`. Retries use the original ID and consume the original reservation. Treat limit and session configuration as fixed across the deployment. With selective recovery enabled, a new leader can admit an order within the conservative desk reservation before replaying other symbols. If the decision depends on another symbol, it fetches that history first. [Desk admission experiment](REPORT.md#shared-desk-risk-during-recovery)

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

`make test` runs 22 integration suites and three selective-recovery fault schedules. They cover WAL integrity, idempotent retries, primary-backup and Raft failover, quorum reads during a partition, clusters of four to nine members, slow followers, venue-driven recovery, snapshot pagination, stale gateway ownership, and risk limits. The lost-client-reply tests verify that retrying a committed `SUBMIT` or `CANCEL` after failover adds no duplicate exchange operation.

```sh
make benchmark BENCHMARK_ARGS='--include-raft --orders 250 --trials 4 --fault-trials 12 --output build/final_modes_results.json'
```

The final build ran four matched 250-order trials and 12 recovery trials per mode on one arm64 macOS host. Latency columns show medians of the per-run percentiles. The single-client throughput includes simulator fill generation.

| Mode | p50 latency | p99 latency | Client events/s | Median recovery |
| --- | ---: | ---: | ---: | ---: |
| WAL only | 505.7 µs | 779.7 µs | 1,625 | 6.53 ms |
| Synchronous primary-backup | 901.8 µs | 1,200.7 µs | 1,021 | 3.37 ms |
| Asynchronous primary-backup | 441.3 µs | 773.2 µs | 2,042 | 3.37 ms |
| Raft | 1,308.4 µs | 2,549.7 µs | 773 | 513.56 ms |

The primary-backup recovery timer assumes immediate operator promotion. The Raft timer includes automatic election. Each mode's final order states matched the simulator. The asynchronous baseline required a client retry to recover an acknowledged order in all 12 partition trials. The venue-aware experiment separately verifies reconstruction while the client is offline. [Final four-mode results and methodology](REPORT.md#final-build-comparison) · [Raw four-mode data](experiments/final_modes_results.json)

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
