# Fault-Tolerant Order Management System

## Abstract

A trading order management system must recover order state after a crash without creating duplicate orders when clients retry. This project implements a C++20 order management system (OMS) with write-ahead logging, a TCP exchange simulator, and synchronous and asynchronous primary-backup replication. The evaluation measures client latency, throughput, restart and promotion time, and order-state consistency under synthetic workloads. In the partition experiments, synchronous replication withheld success while the backup was unreachable. Asynchronous replication acknowledged an order during the partition and required a client retry to recover that order after promotion.

## System design

### Phase A event processing and crash recovery

The OMS handles submissions, cancellations, and execution reports. A client assigns a request ID to each submission or cancellation and an order ID to each order. The OMS writes the intent to a write-ahead log (WAL) before contacting the exchange. The simulated exchange records its own decisions and returns acknowledgments, rejections, and execution reports with per-order sequence numbers. The OMS validates and logs each report before applying the corresponding state transition.

The WAL uses length-delimited records with checksums and calls `fsync` on append. Startup replays complete records and discards an incomplete final record. A complete record with a bad checksum causes startup to fail. The OMS reconciles known orders by retrying unresolved requests with the original request ID and fetching missing reports in sequence. Matching request IDs and payloads let the exchange return the original receipt after a retry. Matching report sequences and contents let the OMS ignore duplicate deliveries.

### Phase B primary-backup replication

The primary sends WAL records to the backup in order. The backup verifies the preceding log digest and checks the contents of already stored records when a transmission overlaps its log. If a replication reply is lost, the primary queries the backup's log position before resuming. An explicit `SYNC` queries the live backup and waits for it to persist the primary's current log prefix.

In synchronous mode, the backup persists the intent before the primary sends it to the exchange. The backup also persists the resulting reports before the OMS returns success. In asynchronous mode, a background worker sends pending records after the primary writes them locally. During failover, the operator takes the old primary out of service before promoting the backup. The promoted node reconciles the orders in its log with the exchange. A new backup can then rebuild from that log.

## Experimental method

The experiment ran on one arm64 macOS host using loopback TCP, one simulated exchange, and separate OMS processes and WAL files. WAL-only operation served as the baseline. Each of three steady-state rounds used the same seeded workload in all three modes, with the run order rotated across rounds. Each run submitted 500 orders and generated a mix of full fills, cancellations, partial fills followed by cancellations, and rejections.

Latency is the client-observed round-trip time for `SUBMIT`, `CANCEL`, and `REPORT`. The benchmark reports the median of the three per-run p50 and p99 values for each mode. Throughput is the number of those client operations divided by the time to complete the full workload, which also includes simulator calls that generate fills. The driver keeps one request outstanding at a time.

The failure experiment repeated each recovery scenario 15 times. WAL-only recovery was timed from the start of the process kill through appending an incomplete record, restarting the OMS, and verifying that an order with a lost acknowledgment had been recovered. Replicated recovery was timed from the start of the primary kill through operator-directed promotion, verification of a previously replicated order, and the first successful new submission. Fault injection used real process termination and a TCP proxy that could interrupt the replication link or drop a reply.

## Integration tests

| Test suite | Verified behavior |
| --- | --- |
| WAL and exchange recovery | Replays persisted exchange decisions, recovers lost submission and cancellation replies, handles duplicate and out-of-order reports, truncates an incomplete frame, and detects checksum corruption |
| Replication retries and backup replacement | Resumes after a lost replica reply, rejects conflicting log entries, detects an unavailable backup, seeds its replacement, and reconciles after promotion |
| Asynchronous link recovery | Replicates locally acknowledged events after the link returns |
| Primary and backup restart | Restores partial, cancelled, and rejected orders from both WALs and continues processing fills |
| Synchronous failover and rejoin | Withholds success when the link is cut and restores redundancy after promotion |
| Asynchronous failover and rejoin | Recovers an acknowledged order through an identical client retry and restores redundancy |

The initial test run exposed a stale acknowledgment in `SYNC`. After the backup stopped, the primary returned its cached replication position as a successful response. The fix refreshes the backup's live position on explicit synchronization. The regression test verifies that `SYNC` reports the outage and copies the existing log to an empty replacement backup when it becomes available. All six integration suites passed with the fix.

## Performance and recovery results

### Latency and throughput

| Mode | p50 latency (µs) | p99 latency (µs) | Client events per second |
| --- | ---: | ---: | ---: |
| WAL only | 456.5 | 683.1 | 1,779 |
| Synchronous | 681.0 | 861.5 | 1,497 |
| Asynchronous | 416.0 | 717.3 | 2,148 |

Synchronous replication increased p50 by 49.17% and p99 by 26.12% relative to WAL-only operation. Its median throughput was 15.88% lower. Asynchronous p99 was 5.00% above the baseline. Median asynchronous throughput was 20.73% higher than the baseline in this sample. Throughput varied substantially between runs, with the WAL-only trials ranging from 1,551 to 4,041 events per second. These local measurements characterize the tested workload and provide limited evidence about the throughput difference between WAL-only and asynchronous operation.

Each mode processed 3,306 timed client operations across its three runs. All 4,500 final order states matched the simulated exchange. Both replication modes also produced byte-identical primary and backup WALs after synchronization in every steady-state run.

### Recovery time and consistency

| Scenario | Median (ms) | Observed range (ms) | Trials with an acknowledged order absent before retry |
| --- | ---: | ---: | ---: |
| WAL restart | 9.40 | 5.42–11.92 | — |
| Synchronous promotion | 4.09 | 2.95–4.95 | 0 of 15 |
| Asynchronous promotion | 4.11 | 3.20–8.86 | 15 of 15 |

In all synchronous partition trials, the OMS returned an unavailable response for the test submission and the exchange had no record of it. In all asynchronous partition trials, the OMS acknowledged the test submission and the exchange recorded it. The order was absent from the promoted OMS until the client retried with the original request ID. Each retry recovered the existing exchange order without creating a duplicate. After the replacement backups caught up, all 45 checked order states per replication mode matched the exchange and the promoted primary's WAL matched the replacement backup's WAL in every trial.

## Discussion

The promotion timer ends when the new primary accepts a fresh submission. Resolving an order acknowledged only by the old primary takes an additional client retry with the original request ID. The same retry contract applies when synchronous mode returns an unavailable response after the OMS has journaled the intent.

The recovery measurements assume immediate operator action and use a small log. The performance measurements reflect a single client on loopback. Exploratory runs configured for nine rounds of 1,000 orders stopped on client timeouts. A stack sample during one stall located the primary in the operating system's TCP socket creation call. The reported steady-state numbers come from the completed 500-order runs.

## Reproduction

```sh
make test
make benchmark BENCHMARK_ARGS='--orders 500 --trials 3 --fault-trials 15 --output build/report_results.json'
```

[Operating instructions](README.md) · [Raw benchmark data](experiments/report_results.json) · [Workload and fault injector](experiments/evaluate.py)
