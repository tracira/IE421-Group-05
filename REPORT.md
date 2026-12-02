# Fault-Tolerant Order Management System

## Abstract

A trading order management system must recover order state after a crash without creating duplicate orders when clients retry. This project implements a C++20 order management system (OMS) with a checksummed WAL, a TCP exchange simulator, synchronous and asynchronous primary-backup replication, and a fixed three-node Raft cluster. The OMS rebuilds positions from venue reports and enforces pre-trade limits. The simulated gateway fences stale writes. The evaluation measures latency, throughput, recovery time, and consistency under synthetic workloads. The async partition tests exposed the acknowledged-order loss window. Venue replay recovered an order and its partial fill without client intervention, and fenced Raft recovered the position before admitting new orders.

## Final build comparison

The final build passed 18 integration suites. The four-mode comparison used four rounds with identical seeded 250-order workloads and 12 recovery trials per mode. This baseline comparison uses the default OMS options. The fenced, venue-aware mode is evaluated separately under fixed-arrival-rate load. All experiments run the services as separate loopback processes on one arm64 macOS host.

| Mode | p50 latency (µs) | p99 latency (µs) | Client events/s | Median recovery (ms) |
| --- | ---: | ---: | ---: | ---: |
| WAL only | 505.7 | 779.7 | 1,625 | 6.53 |
| Synchronous primary-backup | 901.8 | 1,200.7 | 1,021 | 3.37 |
| Asynchronous primary-backup | 441.3 | 773.2 | 2,042 | 3.37 |
| Raft | 1,308.4 | 2,549.7 | 773 | 513.56 |

Each round includes submissions, cancellations, and execution reports. Reported latency values are medians of per-run client RPC percentiles. Throughput includes the exchange calls that generate fills. The driver keeps one request outstanding during this comparison. All 4,000 order cases matched the exchange after catch-up.

The recovery timer covers process restart for WAL-only mode, immediate operator promotion for primary-backup, and automatic election for Raft. In all 12 synchronous partition trials, the OMS withheld success while the replica link was down. In all 12 asynchronous trials, the OMS acknowledged one order absent after promotion and the original request recovered it on retry. The 12 Raft leader-crash trials retained the previously acknowledged order. [Raw final comparison](experiments/final_modes_results.json)

## System design

### Phase A event processing and crash recovery

The OMS handles submissions, cancellations, and execution reports. A client assigns a request ID to each submission or cancellation and an order ID to each order. The OMS writes the intent to a write-ahead log (WAL) before contacting the exchange. The simulated exchange records its own decisions and returns acknowledgments, rejections, and execution reports with per-order sequence numbers. The OMS validates and logs each report before applying the corresponding state transition.

The WAL uses length-delimited records and calls `fsync` on append. The `OMS2` format verifies the header checksum before reading the payload length, then verifies the payload checksum. Recovery truncates a genuinely incomplete `OMS2` tail and rejects a corrupted complete header without changing the file. Complete `OMS1` records still replay. A complete `OMS1` header followed by a short payload requires operator review because its length field has no checksum. The OMS reconciles known orders by retrying unresolved requests with the original request ID and fetching missing reports in sequence. Matching request IDs and payloads let the exchange return the original receipt after a retry. Matching report sequences and contents let the OMS ignore duplicate deliveries.

### Phase B primary-backup replication

The primary sends WAL records to the backup in order. The backup verifies the preceding log digest and checks the contents of already stored records when a transmission overlaps its log. If a replication reply is lost, the primary queries the backup's log position before resuming. An explicit `SYNC` queries the live backup and waits for it to persist the primary's current log prefix.

In synchronous mode, the backup persists the intent before the primary sends it to the exchange. The backup also persists the resulting reports before the OMS returns success. In asynchronous mode, a background worker sends pending records after the primary writes them locally. During failover, the operator takes the old primary out of service before promoting the backup. The promoted node reconciles the orders in its log with the exchange. A new backup can then rebuild from that log.

## Initial baseline method

The experiment ran on one arm64 macOS host using loopback TCP, one simulated exchange, and separate OMS processes and WAL files. WAL-only operation served as the baseline. Each of three steady-state rounds used the same seeded workload in all three modes, with the run order rotated across rounds. Each run submitted 500 orders and generated a mix of full fills, cancellations, partial fills followed by cancellations, and rejections.

Latency is the client-observed round-trip time for `SUBMIT`, `CANCEL`, and `REPORT`. The benchmark reports the median of the three per-run p50 and p99 values for each mode. Throughput is the number of those client operations divided by the time to complete the full workload, which also includes simulator calls that generate fills. The driver keeps one request outstanding at a time.

The failure experiment repeated each recovery scenario 15 times. WAL-only recovery was timed from the start of the process kill through appending an incomplete record, restarting the OMS, and verifying that an order with a lost acknowledgment had been recovered. Replicated recovery was timed from the start of the primary kill through operator-directed promotion, verification of a previously replicated order, and the first successful new submission. Fault injection used real process termination and a TCP proxy that could interrupt the replication link or drop a reply.

## Initial integration tests

| Test suite | Verified behavior |
| --- | --- |
| WAL and exchange recovery | Replays persisted exchange decisions, recovers lost submission and cancellation replies, handles duplicate and out-of-order reports, truncates an incomplete frame, and detects checksum corruption |
| Replication retries and backup replacement | Resumes after a lost replica reply, rejects conflicting log entries, detects an unavailable backup, seeds its replacement, and reconciles after promotion |
| Asynchronous link recovery | Replicates locally acknowledged events after the link returns |
| Primary and backup restart | Restores partial, cancelled, and rejected orders from both WALs and continues processing fills |
| Synchronous failover and rejoin | Withholds success when the link is cut and restores redundancy after promotion |
| Asynchronous failover and rejoin | Recovers an acknowledged order through an identical client retry and restores redundancy |

The initial test run exposed a stale acknowledgment in `SYNC`. After the backup stopped, the primary returned its cached replication position as a successful response. The fix refreshes the backup's live position on explicit synchronization. The regression test verifies that `SYNC` reports the outage and copies the existing log to an empty replacement backup when it becomes available. All six integration suites passed with the fix.

## Initial performance and recovery results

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

## Raft extension

### Consensus and OMS integration

Each of the three fixed members persists its current term, vote, log changes, and commit position in its own WAL. Randomized election timeouts trigger a pre-vote to check whether a majority can support a new term. Voters compare the candidates' last log term and index. The elected leader sends heartbeats and replicates entries with the preceding log index and term. Each follower has an independent replication worker with one RPC in flight. A leader commits a current-term entry once it and one follower have written the entry. Committing that entry also commits its preceding log prefix. A returning follower can replace a conflicting uncommitted suffix. [Raft paper, Sections 5.2–5.4](https://raft.github.io/raft.pdf) · [etcd Raft reference](https://github.com/etcd-io/raft/blob/main/raft.go)

The OMS applies committed entries in order. It waits for an intent to commit before sending the exchange command and waits for the resulting report to commit before returning success. The leader includes the latest commit position in the next append or scheduled heartbeat. The leader first commits a no-op in its own term. Subsequent reads wait for a fresh heartbeat acknowledgment from one follower and apply the committed prefix before serving the read. When the new leader receives its first client command, it reconciles orders already in its committed log with the exchange.

### Four-mode comparison

The initial Raft implementation was measured in four matched runs of 250 synthetic orders per mode and 12 recovery trials per mode on the same arm64 macOS host. The table shows medians across per-run latency percentiles, throughput, and recovery measurements. Primary-backup trials use an immediate operator-directed promotion. Raft recovery includes detecting the leader crash, electing a replacement, checking the recovered orders, and accepting a new submission.

| Mode | p50 latency (µs) | p99 latency (µs) | Client events/s | Median recovery (ms) |
| --- | ---: | ---: | ---: | ---: |
| WAL only | 510.0 | 1,019.3 | 1,582 | 9.25 |
| Synchronous primary-backup | 902.4 | 1,244.4 | 1,025 | 3.40 |
| Asynchronous primary-backup | 439.8 | 777.0 | 2,052 | 3.55 |
| Raft | 1,342.8 | 1,932.2 | 752 | 391.11 |

Compared with synchronous primary-backup in these runs, Raft had 55.27% higher median p99 and 26.62% lower median throughput. Raft recovery ranged from 355.10 to 858.57 ms. All three Raft nodes matched the exchange for all 1,000 order cases checked after steady-state catch-up. Each of the 12 Raft crash trials retained the acknowledged order and recovered an order whose intent was committed before its exchange reply went missing.

In the partition test, the isolated leader returned `ERR RAFT_NO_QUORUM` on a new submission and on a quorum-backed read. The exchange never received the isolated submission. The majority elected a higher-term leader and processed a new order. When connectivity returned, the old leader replaced its conflicting uncommitted suffix, and a full cluster restart retained the committed states. A separate test verified that a node rejected a second vote in the same term after restarting. [Raft comparison raw data](experiments/raft_results.json)

Two additional cases targeted the reply from the OMS to the client. A proxy received and dropped a successful `SUBMIT` or `CANCEL` response before the harness killed the leader. Retrying the original request ID on the replacement leader returned the committed result, left the commit index unchanged, and produced no duplicate exchange operation. After the old leader rejoined, each node returned the same order state. The cancellation case used a partial fill before cancelling the remainder.

### Stalled follower comparison

A loopback proxy held each AppendEntries connection to the first follower open for 250 ms without forwarding the request. That exceeded the leader's 90 ms RPC deadline. The harness isolated that follower's outgoing peer traffic so both binaries used the same majority. Each binary ran three trials of 25 submissions. The table reports medians of the per-trial nearest-rank percentiles.

| Replication implementation | Submission p50 (ms) | Submission p99 (ms) |
| --- | ---: | ---: |
| Sequential | 185.25 | 187.90 |
| Independent follower workers | 1.72 | 2.73 |

The updated leader committed through the healthy follower while the stalled follower stayed behind. This measurement captures the cost of a stalled follower in the test topology. A separate regression test confirmed that an isolated follower rejoined without advancing the term or displacing the leader. Quorum read tests verified that successful reads left the log length unchanged and that a leader isolated from both followers could not serve the read. [Stalled follower raw results](experiments/raft_slow_follower_results.json)

### Healthy replication follow-up

The follow-up ran four seeded steady-state trials of 250 orders per mode with all followers healthy. It also repeated the 12 recovery trials per mode with the same scenarios and timing boundaries. The timed steady-state workload covers submissions, cancellations, and reports.

| Mode | p50 latency (µs) | p99 latency (µs) | Client events/s | Median recovery (ms) |
| --- | ---: | ---: | ---: | ---: |
| WAL only | 610.6 | 935.5 | 1,484 | 7.64 |
| Synchronous primary-backup | 1,064.5 | 1,380.1 | 906 | 3.77 |
| Asynchronous primary-backup | 507.1 | 939.3 | 1,789 | 3.89 |
| Updated Raft | 2,098.6 | 3,553.3 | 480 | 499.81 |

Every final order state matched the exchange after catch-up. Raft retained the acknowledged order in all 12 leader-crash trials. Automatic recovery ranged from 392.96 to 594.29 ms. [Healthy follower raw results](experiments/raft_healthy_results.json)

Median Raft p99 was 1.93 ms in the historical four-mode run and 3.55 ms in the follow-up. To account for variation between runs, the harness also ran four matched Raft pairs on the same host, using the preserved initial executable and the updated one. Each pair used the same seed and 250 orders, and the run order alternated.

| Raft binary | p50 latency (µs) | p99 latency (µs) | Client events/s |
| --- | ---: | ---: | ---: |
| Initial | 1,413.7 | 3,119.0 | 660 |
| Updated | 1,857.9 | 2,606.5 | 607 |

In the interleaved sample, updated Raft lowered p99 by 16.43%, raised p50 by 31.42%, and reduced throughput by 8.07%. The results show a mixed healthy-path effect alongside the large stalled-follower improvement. [Matched trial data](experiments/raft_healthy_results.json)

### Commit announcement coalescing

The next change deferred commit announcements to the next scheduled heartbeat or append. The benchmark compared two otherwise identical executables carrying the same RPC counters. It alternated their run order across four matched pairs of 250 orders with healthy followers. The harness sampled the leader's outbound AppendEntries counters immediately before and after each timed workload. The empty count is the subset that carried no log entries.

| Commit announcement | AppendEntries per order | Empty AppendEntries per order | p50 latency (µs) | p99 latency (µs) | Client events/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Immediate | 15.208 | 7.604 | 2,086.6 | 3,006.0 | 498 |
| Next append or heartbeat | 7.608 | 0.000 | 1,552.1 | 2,252.0 | 682 |

The change reduced median AppendEntries attempts per order by 49.97%, lowered p50 by 25.62%, and increased throughput by 36.89% in these loopback trials. With clients idle after a final submission, both followers still applied its commit after receiving a heartbeat. All 14 integration suites passed, including the isolated-leader read test. [Commit announcement raw results](experiments/raft_commit_coalescing_results.json)

## Venue-aware recovery and risk controls

The simulated exchange exposes an ordered replay stream and a working-order snapshot as of a selected stream position. During recovery, the OMS replays submissions and execution reports through a fixed position, verifies the snapshot, and persists its replay cursor. Venue order and execution IDs identify reports, including fills on orders missing from the promoted node's WAL. The OMS holds new submissions until recovery succeeds.

Fenced mode gives the active Raft leader exclusive write ownership for one simulated venue session. After committing an entry in its term, the leader records its term and ID at the gateway. The gateway verifies both on each submission and cancel. A partition test kept the former leader running and verified that the gateway refused its stale messages, including after the gateway process restarted. Pre-trade checks cover order quantity, ticks, notional, and per-instrument exposure. Exposure includes working orders and the absolute net filled position. The pending-cancel test confirmed that the remaining quantity stayed reserved until the cancellation report arrived.

### Time to safe trading

Each scenario began with an accepted order whose acknowledgment went missing. After the active process died, the venue filled 4 of the 10 units while the client was offline. The replacement recovered the fill, the 6 working units, and the original order without a client retry. The asynchronous scenario also cut the replication link before submission, leaving the replacement with no local record of the order. The Raft scenario began with a committed intent. Safe trading was measured at the successful `READY` response after the gateway claim, when applicable, and venue reconciliation.

| Milestone | Median (ms) | Range (ms) |
| --- | ---: | ---: |
| Asynchronous crash to safe trading | 7.580 | 6.316–9.260 |
| Asynchronous venue reconnect to safe trading | 4.620 | 2.978–4.811 |
| Raft crash to observed election | 508.772 | 482.522–514.775 |
| Raft crash to safe trading | 512.674 | 486.475–518.867 |

Five trials per scenario ran on one arm64 macOS host over loopback. The asynchronous harness promoted immediately and briefly blocked the venue link to verify that a new order was rejected during recovery. Raft election time includes detection and polling until a higher-term leader reported its role. In the paired Raft samples, the median interval from observing that election to safe trading was 3.953 ms.

### Fixed-arrival-rate load

The driver scheduled 250 new submissions per rate independently of previous responses. It measured time from scheduled arrival to reply and recorded the peak number waiting for a client worker. The fenced Raft server timestamped intent commit, venue send and reply, and report commit. All 1,000 orders succeeded and appeared at the simulator.

| Offered orders/s | Completed orders/s | Peak driver queue | p50 end-to-end (ms) | p99 end-to-end (ms) |
| --- | ---: | ---: | ---: | ---: |
| 100 | 100.223 | 1 | 4.344 | 13.124 |
| 300 | 299.875 | 1 | 3.205 | 4.473 |
| 700 | 591.186 | 10 | 37.329 | 66.771 |
| 1,400 | 502.346 | 132 | 165.986 | 317.495 |

At 300 orders/s, median intent commit, venue RPC, and report commit took 0.419 ms, 0.231 ms, and 0.441 ms respectively. At 1,400 orders/s, p99 server processing was 2.921 ms while p99 driver queue time reached 257.347 ms. The higher offered rates produced a backlog in these short loopback workloads. [Venue and load trial data](experiments/venue_evaluation.json)

### Fenced Raft failover under load

We ran a 2×2 experiment with 25 or 250 seeded working orders at 200 or 1,400 offered events/s. Each phase scheduled 200 operations, comprising 190 submissions, five fills, and five cancels. The seeded orders gave the fill and cancel operations distinct targets. The driver killed the leader after scheduling the first phase and took a venue watermark for counting working orders at the start of the outage. The simulator applied five additional partial fills while the leader was down. Second-phase arrivals followed the same fixed schedule, with delivery held until the recovery audit finished.

The driver recorded when it observed a higher-term leader and when that leader replied `READY`. It then read the venue watermark and submitted one probe order on a separate instrument. The probe timing includes that watermark read and excludes the audit. Before releasing queued requests, the audit compared the OMS and venue order states, checked the five outage fills and acknowledged operations, and independently calculated filled position and reserved exposure from venue state. After replaying uncertain requests with their original IDs and draining queued work, the harness verified all orders and checked the venue's receipt count for duplicate effects.

All 40 trials passed both audits, with no duplicate effects across 20,740 final order cases. Each row summarizes ten trials on one arm64 macOS host. The timing columns show medians in milliseconds. The election-to-`READY` column uses the paired interval from each trial.

| Seeded orders | Offered events/s | Working at crash | Crash to election | Election to `READY` | Crash to `READY` | Crash to first new order |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 25 | 200 | 210 | 490.0 | 88.5 | 581.5 | 584.1 |
| 25 | 1,400 | 99.5 | 490.6 | 52.8 | 537.7 | 539.7 |
| 250 | 200 | 435 | 521.8 | 141.1 | 665.2 | 666.9 |
| 250 | 1,400 | 333 | 522.5 | 120.4 | 648.3 | 650.3 |

Election accounted for most of the downtime in all four conditions. At both rates, the larger working book took longer to reconcile after election. At 1,400 offered events/s the driver had a median of 78–86.5 requests queued at the crash, compared with zero at 200 events/s. Fewer submissions reached the venue before the crash at the higher rate, yielding a smaller working book in each matched seed condition. The experiment therefore measures recovery for different realized book sizes and backlogs together. The dedicated probe measures when one new order can succeed. The time to drain the queued workload falls outside that interval. [Raw trial data](experiments/raft_failover_load_results.json)

![Fenced Raft failover timing by offered rate and working-order count. Points show medians and lines show observed ranges.](experiments/raft_failover_load.png)

## Reproduction

```sh
make test
make benchmark BENCHMARK_ARGS='--orders 500 --trials 3 --fault-trials 15 --output build/report_results.json'
make benchmark BENCHMARK_ARGS='--include-raft --orders 250 --trials 4 --fault-trials 12 --output build/final_modes_results.json'
python3 experiments/evaluate.py raft-slow-follower --orders 25 --trials 3 --output build/raft_slow_follower.json
python3 experiments/evaluate.py venue-load --orders 250 --rates 100,300,700,1400 --fault-trials 5 --output build/venue_evaluation.json
python3 experiments/evaluate.py raft-failover-load --orders 200 --working-orders 25,250 --rates 200,1400 --trials 10 --output build/raft_failover_load_results.json
```

The [demo guide](DEMO.md) walks through the order lifecycle, the failover demonstration, and how to explain the measurements. To repeat the paired commit-announcement experiment, pass a preserved baseline executable supporting `RAFT_STATS`. [Benchmark driver](experiments/evaluate.py)

### Experiment data

| Data file | Experiment |
| --- | --- |
| [Final four-mode results](experiments/final_modes_results.json) | Final build, four steady-state and 12 recovery trials per mode |
| [Venue evaluation](experiments/venue_evaluation.json) | Time to safe trading and graded offered load |
| [Fenced Raft failover under load](experiments/raft_failover_load_results.json) | Four load and book-size combinations, ten leader crashes each |
| [Commit announcements](experiments/raft_commit_coalescing_results.json) | Matched immediate and coalesced announcements |
| [Healthy follower comparison](experiments/raft_healthy_results.json) | Updated Raft and paired healthy-follower trials |
| [Stalled follower results](experiments/raft_slow_follower_results.json) | Sequential and parallel replication with a stalled follower |
| [Initial Raft results](experiments/raft_results.json) | First four-mode comparison |
| [Primary-backup report results](experiments/report_results.json) | Three-mode evaluation with 15 recovery trials per mode |
| [Initial smoke benchmark](experiments/results.json) | Early three-mode run with one recovery trial per mode |
