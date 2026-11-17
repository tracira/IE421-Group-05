# Fault-Tolerant Order Management System

IE 421 Group 05 built a C++20 order management system (OMS) that processes submissions, cancellations, and execution reports over TCP. It uses a write-ahead log (WAL) to recover after a crash and supports synchronous and asynchronous primary-backup replication. A simulated exchange and synthetic workloads let you run the full system on one machine.

## Quick start

You need a C++20 compiler and Make. The supplied build targets macOS and Linux. The integration tests and benchmark also use Python 3.9 or later and require local TCP sockets.

```sh
git clone https://github.com/tracira/IE421-Group-05.git
cd IE421-Group-05
make
make test
```

The executable is `build/oms`. Run `build/oms --help` for process and client options.

## Architecture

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
| `RECONCILE [order_id]` | Primary | Fetches missing reports and retries unresolved intents for one order or all orders in the OMS log. |
| `SYNC` | Primary with a backup | Checks the live backup and waits for it to persist the current WAL prefix. |
| `PROMOTE` | Backup | Records the role change on disk and runs reconciliation. Fence the old primary first. |
| `FILL <request_id> <order_id> <quantity>` | Exchange | Applies a simulated fill and returns the execution report. The quantity is the incremental fill. |
| `DROP_NEXT SUBMIT` or `DROP_NEXT CANCEL` | Exchange | Drops the next successful reply after the exchange records the operation. |

An order view is `OK <order_id> <state> <cumulative_filled> <original_quantity> <last_sequence>`. While an exchange decision is pending, the OMS can return `PENDING_NEW` or `PENDING_CANCEL`. Exchange report states are `OPEN`, `PARTIAL`, `FILLED`, `CANCELLED`, and `REJECTED`.

A clean bulk reconciliation returns `OK <succeeded>`. An order-specific failure produces `OK <succeeded> FAILED <failed> <order_id>=<error> ...` and the scan continues. The reply includes up to 100 failure details and an `OMITTED <count>` field when more failures occurred. The process logs every failed order. A transport outage stops the scan and returns `ERR UNAVAILABLE`.

## Crash recovery and controlled failover

The OMS writes each intent to its WAL before contacting the exchange. It also journals accepted execution reports. Each process locks its WAL and calls `fsync` before acknowledging appended records at that node. Startup replays the log and reconciles known orders. If an exchange reply goes missing, retry the original request with the same ID and arguments. The exchange journals its decisions and can return the original receipt after a restart.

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

## Tests and benchmark

`make test` launches the OMS and exchange on loopback and checks WAL and exchange replay, lost acknowledgments, report ordering, per-order reconciliation failures, replication divergence, standby replacement, and failover in both modes.

```sh
make benchmark BENCHMARK_ARGS='--orders 500 --trials 3 --fault-trials 15 --output build/benchmark.json'
```

The recorded benchmark used three 500-order steady-state trials per mode and 15 recovery trials per mode on one arm64 macOS host. The latency columns are medians of the per-trial percentiles. Throughput includes the driver calls that generate exchange fills.

| Mode | p50 latency | p99 latency | Client events/s | Median restart or promotion |
| --- | ---: | ---: | ---: | ---: |
| WAL only | 456.5 µs | 683.1 µs | 1,779 | 9.40 ms |
| Synchronous | 681.0 µs | 861.5 µs | 1,497 | 4.09 ms |
| Asynchronous | 416.0 µs | 717.3 µs | 2,148 | 4.11 ms |

In all 15 asynchronous partition trials, one acknowledged order was absent after promotion until the client retried. The synchronous primary withheld success in all 15 equivalent trials. After recovery and catch-up, the checked order states matched the simulator. The report describes the measurement boundaries, observed ranges, and TCP socket stall seen in larger exploratory runs. [Project report](REPORT.md) · [Raw results](experiments/report_results.json)

## Project scope and layout

The prototype uses a trusted TCP interface and operator-controlled failover. It evaluates synthetic orders, loopback networking, and process crashes. WAL checksums cover record payloads. A corrupted final length field can make recovery interpret a complete record as an incomplete tail. Raft is an optional project extension.

| Path | Contents |
| --- | --- |
| [`src/`](src/) | C++ order state machine, WAL, TCP transport, exchange, and replication services |
| [`experiments/evaluate.py`](experiments/evaluate.py) | Integration tests, fault injection, and benchmark driver |
| [`experiments/report_results.json`](experiments/report_results.json) | Measured steady-state and recovery trials |
| [`REPORT.md`](REPORT.md) | System design, experimental method, and results |
| [`Meeting Notes/`](Meeting%20Notes/) | Group project notes and recordings |
