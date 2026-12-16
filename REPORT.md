# Fault-Tolerant Order Management System

**IE 421 · Group 05 · Final report**

## Abstract

An exchange accepts a ten-unit buy, but its acknowledgment never reaches the order management system (OMS). The leader crashes. Four units fill while the client is offline. **When can the replacement safely accept another order?** A new leader can have a valid majority and still be missing the fill. Our C++20 OMS recovers the four-unit position and six working units from a simulated exchange, preserving all ten units of exposure without a client retry.

We compared local crash recovery, two primary-backup policies, and Raft. In five fenced Raft trials, median time from crash to observed election was 508.8 ms and median time to safe trading was 512.7 ms. When a network partition also cut the majority off from the exchange, the new leader refused orders until venue access returned. We then tested whether every instrument must wait for full recovery. With a shared desk limit, the replacement admitted 36 of 42 safe orders without querying the other instrument and rejected all six unsafe orders under the targeted policy.

## Research questions

1. **Which acknowledgments survive a failure?** We compare [four durability policies](#final-build-comparison) and check the promoted node before the client retries.
2. **What must happen after election?** We measure [venue reconciliation](#time-to-safe-trading) and independently interrupt [replica and exchange connections](#availability-during-an-asymmetric-network-partition).
3. **How much history does the next order require?** We compare [selective recovery](#selective-instrument-recovery) with a full replay, then test [orders that share a desk limit](#shared-desk-risk-during-recovery).

## Failure model and success criteria

The OMS and exchange run as separate processes with independent durable logs. We inject process crashes, lost replies, delayed messages, and network partitions. The exchange can continue filling orders during an OMS outage. We assume a dedicated venue session, stable request IDs across retries, and a venue that retains decisions and ordered reports.

We check three outcomes separately. Retrying an accepted submission with the same ID and arguments must leave exactly one exchange order. A rejected risk check must leave none. Recovered fills and working quantities must agree with the venue at the chosen replay point. Before admitting an order, the OMS must account for every unresolved outcome that could make it exceed a configured limit. A final state comparison alone would miss an unsafe admission during recovery.

## Final build comparison

The archived four-mode comparison used three Raft nodes. The revision that introduced the [results](experiments/final_modes_results.json) (`7cc6380`) had 18 core integration suites. The current [test suite](#reproduction) also covers larger clusters and subsequent extensions. Each of four rounds used a different seed and the same 250 orders across all modes. We rotated the mode order and ran 12 separate recovery trials per mode. Venue replay and gateway fencing were disabled for this comparison. The fenced, venue-aware mode is evaluated separately under fixed-arrival-rate load. The reported timings come from separate processes communicating over loopback on one arm64 macOS host.

| Mode | p50 latency (µs) | p99 latency (µs) | Client events/s | Median recovery (ms) |
| --- | ---: | ---: | ---: | ---: |
| WAL only | 505.7 | 779.7 | 1,625 | 6.53 |
| Synchronous primary-backup | 901.8 | 1,200.7 | 1,021 | 3.37 |
| Asynchronous primary-backup | 441.3 | 773.2 | 2,042 | 3.37 |
| Raft | 1,308.4 | 2,549.7 | 773 | 513.56 |

Each round includes submissions, cancellations, and execution reports. Reported latency values are medians of per-run client RPC percentiles. Throughput counts client operations per second. The elapsed time includes simulator calls to generate fills, but the event count excludes those calls. The driver keeps one request outstanding during this comparison. All 4,000 order cases matched the exchange after catch-up.

**Recovery times have different endpoints.** The WAL timer includes an incomplete tail write, restart, and verification of a recovered order. The primary-backup timer assumes immediate operator promotion and ends after a fresh order succeeds, before the missing request is retried. The Raft timer includes automatic election, reads of two recovered orders, and a successful new submission. The separate [venue experiment](#time-to-safe-trading) ends at `READY`.

In all 12 synchronous partition trials, the OMS withheld success while the replica link was down. In all 12 asynchronous trials, the OMS acknowledged one order absent after promotion and the original request recovered it on retry. The 12 Raft leader-crash trials retained the previously acknowledged order. [Raw final comparison](experiments/final_modes_results.json)

## System design

The [C++ executable](src/main.cpp) runs as an OMS node, an exchange simulator, or a command-line client. Clients use [TCP](src/tcp.cpp) to send orders to the active OMS. The [order book](src/orders.cpp) tracks each order from pending submission through execution, cancellation, or rejection. The [service layer](src/services.cpp) coordinates storage, replication, and venue requests.

| Configuration | What the active node can recover |
| --- | --- |
| Local [WAL](src/storage.cpp) | A restarted node replays its own log and reconciles known orders. |
| Primary-backup | The promoted backup starts from its persisted prefix. The operator must take the former primary out of service. |
| [Raft](src/raft.cpp) | An elected leader applies the committed prefix. A quorum alone cannot reveal fills that occurred only at the venue. |
| `--venue-recovery on` | The active node can discover orders and fills missing from its log through a dedicated venue feed. |
| `--gateway-session` with Raft | A matching session on the exchange and nodes enables venue recovery, write fencing, and OMS pre-trade limits. |
| `--selective-recovery on` with fenced Raft | The leader can refresh one instrument before global recovery completes. The optional desk cap can require additional instruments. |

The first three rows are alternative durability policies. The remaining rows describe features layered on those policies. The [setup guide](README.md) covers local processes and virtual machines.

### Phase A event processing and crash recovery

The OMS handles submissions, cancellations, and execution reports. A client assigns a request ID to each submission or cancellation and an order ID to each order. The OMS writes the intent to a write-ahead log (WAL) before contacting the exchange. The simulated exchange records its own decisions and returns acknowledgments, rejections, and execution reports with per-order sequence numbers. The OMS validates and logs each report before applying the corresponding state transition.

The WAL uses length-delimited records and calls `fsync` on append. The `OMS2` format verifies the header checksum before reading the payload length, then verifies the payload checksum. Recovery truncates a genuinely incomplete `OMS2` tail and rejects a corrupted complete header without changing the file. Complete `OMS1` records still replay. A complete `OMS1` header followed by a short payload requires operator review because its length field has no checksum. The OMS reconciles known orders by retrying unresolved requests with the original request ID and fetching missing reports in sequence. Matching request IDs and payloads let the exchange return the original receipt after a retry. Matching report sequences and contents let the OMS ignore duplicate deliveries.

### Phase B primary-backup replication

The primary sends WAL records to the backup in order. The backup verifies the preceding log digest and checks the contents of already stored records when a transmission overlaps its log. If a replication reply is lost, the primary queries the backup's log position before resuming. An explicit `SYNC` queries the live backup and waits for it to persist the primary's current log prefix.

In synchronous mode, the backup persists the intent before the primary sends it to the exchange. The backup also persists the resulting reports before the OMS returns success. In asynchronous mode, a background worker sends pending records after the primary writes them locally. During failover, the operator takes the old primary out of service before promoting the backup. The backup persists its promotion marker and attempts reconciliation. A successful `PROMOTE` confirms the role change. With venue recovery enabled, `READY` separately checks whether the promoted node can resume trading. A new backup can then rebuild from that log.

### Raft consensus and OMS integration

A cluster has a fixed membership of at least three nodes. The membership list must fit in one 512-byte WAL record. A node rejects a different membership on restart. Elections, commits, and quorum reads require a majority of `floor(N / 2) + 1` members, including the leader for commits and reads. A five-node cluster can therefore lose two nodes and still make progress if the remaining three can communicate. Trading also requires access to the venue.

Each member persists its current term, vote, log changes, and commit position in its own WAL. Randomized election timeouts trigger a pre-vote to check whether a majority can support a new term. Candidates request votes in parallel. Voters compare the candidate’s last log term and index with their own. The elected leader sends heartbeats and replicates entries with the preceding log index and term. Each follower has an independent replication worker with one RPC in flight. A leader commits a current-term entry once a majority has persisted it. Committing that entry also commits its preceding log prefix. A returning follower can replace a conflicting uncommitted suffix. [Raft paper, Sections 5.2–5.4](https://raft.github.io/raft.pdf) · [etcd Raft reference](https://github.com/etcd-io/raft/blob/main/raft.go)

The OMS applies committed entries in order. It waits for an intent to commit before sending the exchange command and waits for the resulting report to commit before returning success. The leader includes the latest commit position in the next append or scheduled heartbeat. The leader first commits a no-op in its own term. A leader serving `GET` confirms a fresh majority and applies the committed prefix. The diagnostic `INSPECT` reads local committed state and can lag behind the leader. A new leader begins reconciliation on demand. In selective mode, `SUBMIT`, `READY ES`, and `RISK ES` can take the instrument-specific path. An unqualified `READY` requests global recovery.

### Testing quorum boundaries

The [integration harness](experiments/evaluate.py) checks leader replacement and rejoin in four-, five-, and seven-node clusters. At the minimum majority, a new order succeeds. Removing one more node makes both `GET` and `SUBMIT` return `ERR RAFT_NO_QUORUM`. The exchange has no record of the blocked order. Restoring a majority lets the same request succeed.

In a five-node partition, the original leader and one follower could still communicate, but only the other three nodes could elect a leader and commit a new order. All five agreed after the links healed. In a nine-node test, the leader crashed while three other members were unreachable. The remaining five elected a replacement, committed a new order, and read the earlier order. These are functional tests. The Raft performance studies used three nodes.

## Venue-aware recovery and risk controls

The simulated exchange exposes an ordered replay stream and a working-order snapshot as of a selected stream position. During recovery, the OMS replays submissions and execution reports through a fixed position, verifies the snapshot, and persists its replay cursor. Venue order and execution IDs identify reports, including fills on orders missing from the promoted node's WAL. In global recovery mode, all new submissions wait for that check. Selective recovery can authorize an individual submission earlier when the relevant risk checks succeed.

Fenced mode gives the active Raft leader exclusive write ownership for one simulated venue session. After committing an entry in its term, the leader records its term and ID at the gateway. The gateway verifies both on each submission and cancel. A partition test kept the former leader running and verified that the gateway refused its stale messages, including after the gateway process restarted. In fenced mode, the [risk checks](src/risk.cpp) validate quantity, price in ticks, per-order notional (quantity × ticks), and instrument exposure before recording a new submission. The OMS reserves `abs(filled buys − filled sells) + working buys + working sells`. A retry with identical arguments reuses the original reservation. Reusing the ID with different arguments returns `ERR REQUEST_CONFLICT`. The pending-cancel test confirmed that the remaining quantity stayed reserved until the cancellation report arrived.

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

### Controlled recovery study

The load experiment changed both the number of working orders and the amount of queued traffic. This study asks how much time the OMS spends verifying working orders and recovering missed execution reports once it observes a replacement leader. Raft's Leader Completeness property gives the replacement the committed OMS history. Exchange events produced during the outage are a separate source of state. The exchange simulator exposes its own replay protocol. [Raft paper, §§5.4 and 8](https://raft.github.io/raft.pdf)

Each trial creates 250 known 20-unit orders and generates one preparatory report on each of the last 225. Filling all 20 units leaves 25 orders working. Filling one unit leaves 250 working. This holds the number of known orders and the pre-crash venue history length fixed. The harness catches the old leader up and waits until every node has committed through that point. After killing the leader it generates zero or 100 additional one-unit fills, spread across the same first 25 orders. Each of those orders stays working. The harness finishes injecting fills before it polls for the new leader or requests readiness.

The baseline issues one working-order snapshot request per row. We tested an alternative that fetches up to 32 rows per request at the same watermark and validates each row against the recovered book. Each of ten blocks interleaves both implementations and all four workload combinations in seeded random order. The analysis estimates factor effects as mean differences within each block and uses percentile intervals from 10,000 bootstrap resamples of the block contrasts. [NIST factorial design example](https://itl.nist.gov/div898/handbook/pri/section3/pri3332.htm)

The outer timer measures observed higher-term election to the `READY` reply. The replacement measures venue replay, working-order verification, and final per-order reconciliation, including the number of venue requests in each stage. Other time includes the leader's quorum checks, applying committed entries, gateway claims, the final feed refresh, and client transport. After `READY`, the harness verifies every order against the venue and the expected state, checks aggregate exposure, tries a stale-leader write, replays original request IDs to check idempotency, and confirms a fresh order can trade.

All 80 trials passed the recovery checks, covering 20,000 order comparisons. In all trials the venue watermark was 725 and the Raft commit index was 976 before the crash. The table shows mean election-to-`READY` time and paired savings in milliseconds. Brackets show 95% bootstrap intervals.

| Working orders | Missed reports | One order per request | 32 orders per request | Time saved [95% interval] |
| ---: | ---: | ---: | ---: | ---: |
| 25 | 0 | 22.4 | 17.0 | 5.4 [0.7, 9.6] |
| 25 | 100 | 94.8 | 85.1 | 9.7 [−10.2, 31.4] |
| 250 | 0 | 106.6 | 69.7 | 36.9 [24.2, 49.6] |
| 250 | 100 | 142.2 | 113.8 | 28.4 [12.8, 45.2] |

In the baseline, increasing the working book from 25 to 250 orders added **65.8 ms** [48.8, 81.7], averaging over the two report counts. Snapshot verification added 42.6 ms and reconciliation added 29.0 ms. The estimate for replay was −5.8 ms [−18.9, 6.1], with the same number of replay requests. Adding 100 missed reports increased the overall interval by **54.0 ms** [40.8, 66.2], averaging over the two book sizes. Replay itself took 78.5 ms longer. It fetched and committed 100 additional reports, while the subsequent stages ran faster in those trials despite unchanged request counts.

The effects interacted. The 100 missed reports added 72.4 ms with 25 working orders and 35.6 ms with 250 working orders, a difference of −36.8 ms [−61.5, −13.8]. The experiment identifies the interaction and its timing by stage. It leaves open which runtime mechanism made later stages faster after a longer replay. The baseline effects on crash-to-observed-election time were also inconclusive, with both intervals spanning zero.

Batching reduced the large book's snapshot calls from 251 to 8 and cut mean election-to-`READY` time by **28–37 ms**, depending on the report count. The small book's calls fell from 26 to 1. Its end-to-end savings with 100 missed reports were inconclusive. After batching, reconciliation took most of the measured phase time for the large book with no missed reports. Replay took most of it when reports were missing. [Raw trial data](experiments/recovery_study_results.json) · [Analysis and chart source](experiments/plot_recovery_study.py)

![Mean election-to-READY time by recovery stage in each workload, using snapshot pages of one or 32 orders.](experiments/recovery_study.png)

The estimates apply to one arm64 macOS host, one simulated venue session, and two levels of each workload factor. The cluster started fully caught up, the outage fills finished before the harness observed a new leader, and there was no overlapping client load during recovery. Ten blocks characterize run-to-run variation under this design. More levels or multi-host runs would be needed to estimate scaling beyond these conditions.

### Availability during an asymmetric network partition

We tested whether the Raft majority could resume order entry when exchange connectivity and peer connectivity failed independently. All three OMS processes stayed running. The harness cut peer traffic in both directions between the original leader and the other two nodes, leaving those two connected to each other. The original leader retained its venue path in both conditions. The majority either kept its venue paths or lost both until at least 300 ms after the harness observed its election. Twelve blocks each ran both conditions in seeded random order.

The exchange partially filled an acknowledged 10-unit order after the peer links were cut. The harness observed election through the replacement's higher-term `STATUS` and gateway takeover through the first successful claim response on its venue link. It timed `READY` and the first successful new submission separately. While the majority's venue links were blocked, the harness tried both `READY` and a new submission against the elected leader. It checked that neither a gateway claim nor the attempted order reached the exchange during that interval.

After takeover, the harness replayed delayed writes bearing the old owner's actual term and identity through its still-connected venue path. It also sent a new submission to the old OMS directly. After healing the peer links, it verified each replica's term, leader, committed index, log tail, and local order state against the venue. Repeating the original acknowledged request verified idempotency. [Partition harness](experiments/partition_study.py)

All 24 trials passed. The table shows medians in milliseconds.

| Majority-to-venue path | Partition to election | Partition to takeover | Partition to `READY` | Election to `READY` | Heal to replica commit |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reachable | 482.1 | 485.2 | 497.0 | 13.7 | 54.9 |
| Blocked, then restored | 490.5 | 801.4 | 812.1 | 321.5 | 56.4 |

The majority elected a replacement in every trial. When it could reach the exchange, it could recover and resume trading while the old leader remained isolated. In all 12 trials with both majority-to-venue paths cut, the elected leader returned `ERR RECOVERY_PENDING` for readiness and for a new submission during the cut. The median time to `READY` after venue access returned was 17.3 ms. The 321.5 ms election-to-`READY` median includes the deliberate hold after observed election and will depend on how long the venue path stays unavailable.

In both conditions the gateway rejected the old owner's delayed submission and cancel after takeover. The isolated OMS returned `ERR RAFT_NO_QUORUM` and retained an uncommitted proposal. Once peer links healed, all three replicas converged to the same committed index and order states. Each recovered the original order with 4 filled and 6 still working. The venue recorded exactly two unique orders and one fill per trial. [Raw partition data](experiments/partition_study_results.json)

![Partition-to-election and partition-to-readiness milestones, with a second panel measuring from observed election.](experiments/partition_study.png)

Each Raft node and the simulated exchange used a separate process on one host. Per-link TCP proxies controlled which participants could communicate. The resulting timings describe process and link failures on loopback. They exclude host failures and inter-machine network delays.

### Selective instrument recovery

This experiment asks whether the replacement can safely admit an order for one instrument while another instrument has unreplayed reports. The per-instrument risk measure sums the absolute net position and working quantity. A fill can increase the first term by at most the amount it removes from the second. The candidate relies on that upper bound, committed reservations for unresolved submissions, and the gateway's term check. A finite ordered cut therefore suffices for the next admission even while the exchange publishes later fills. [Protocol and safety argument](experiments/selective/PROTOCOL.md)

An empty NQ working snapshot is consistent with both a fully filled buy and a canceled buy. The first history carries position and the second releases exposure. We added a venue query for the complete ordered per-instrument subsequence through a fixed global watermark, with up to 32 records per response. The query includes terminal orders. The index is reconstructed on exchange restart, and the OMS retains the per-instrument verification cursor for the current term. A replacement uses durable reports and request IDs to replay idempotently from the global committed cursor. [Chubby sequencers](https://www.usenix.org/legacy/event/osdi06/tech/full_papers/burrows/burrows_html/) · [Raft paper](https://raft.github.io/raft.pdf)

The bounded model explores three ownership epochs and two instruments. It found no safety violation in 24,404 reachable states and 104,344 transitions for the modeled protocol. It found replayable violations when it trusted working orders alone, skipped pending reservations, accepted obsolete owners, or duplicated a retry. The process harness runs the filled and canceled histories against the C++ exchange and Raft nodes. It crashes a replacement after one page of replay reaches a surviving replica, then retries under a third leader. A separate case applies a same-instrument fill after the new leader captures its cut. The venue proxy independently reconstructs exposure and checks it when the exchange accepts each new order. [Model results](experiments/selective/model_results.json) · [Process tests](experiments/selective/integration.py)

Every performance trial used 30 working orders per instrument, 48 outage fills, 16 additional fills scheduled at 8 ms intervals after observing election, and three new submissions per instrument. We kept these counts fixed while putting all outage fills in ES, all in NQ, or splitting them evenly. Each condition ran at two added venue RPC delays, 0 and 2.5 ms. Ten randomized blocks matched Global and Selective runs with the same request priority. Each instrument went first in half of the paired runs per condition. Both modes used snapshot pages of 32 for full recovery and the same venue binary. The comparison records venue admission times, client replies, venue calls through the final unqualified `READY`, and a 250 ms deadline for each instrument’s first order. Admission latency starts at observed election. The deadline clock starts when the driver offers that instrument’s first order and stops at venue admission. The full-ready timer includes the six scheduled submissions. [Benchmark harness](experiments/selective/study.py)

All 120 trials completed with 720 post-election admissions checked by the independent exposure oracle. Between 9 and 16 continuing fills landed before full readiness in every run. The table reports the mean of the paired differences in milliseconds, with 95% intervals from 10,000 bootstrap resamples of the matched blocks. Positive differences indicate earlier completion under Selective recovery.

| Outage fill location | Added delay per venue call | First requested instrument, time saved | Full `READY`, time saved |
| --- | ---: | ---: | ---: |
| ES only | 0 ms | 66.5 [53.9, 79.0] | −13.3 [−26.6, −0.2] |
| NQ only | 0 ms | 69.4 [53.1, 86.8] | −7.8 [−22.1, 7.1] |
| Split | 0 ms | 79.9 [67.6, 92.2] | 10.3 [−7.8, 27.1] |
| ES only | 2.5 ms | 741.4 [683.0, 797.4] | 8.2 [−52.2, 63.8] |
| NQ only | 2.5 ms | 740.7 [702.9, 778.1] | 22.1 [−23.9, 65.7] |
| Split | 2.5 ms | 744.6 [705.3, 781.6] | 10.0 [−21.9, 46.7] |

With 2.5 ms of delay, the median admission time for the first requested instrument was 37–43 ms after election for Selective, compared with 788–807 ms for Global. With concentrated missed fills in ES, NQ's median fell from 803.9 to 50.8 ms. With concentrated missed fills in NQ, ES's median fell from 798.5 to 44.8 ms. Every first admission under Global missed the 250 ms deadline in the delayed runs (60 of 60), while all 60 under Selective met it. Both modes met every deadline in the runs with zero added delay.

Most full-recovery intervals span zero. In the ES-only condition with zero added delay, Selective took 13.3 ms longer on average to reach full `READY`. At zero added delay it also used about 6–10 more venue calls per run through full readiness. With added delay the median venue-request count was 168–169 under Selective and 169 under Global. Selective advanced when an instrument could trade while still performing a global pass for unqualified `READY`. The estimates combine instrument-specific gating with indexed, batched replay. A separate experiment would be needed to estimate their individual contributions. [Raw results](experiments/selective/study_results.json) · [Analysis source](experiments/selective/analyze.py)

![Mean paired time saved by selective recovery for the first requested instrument and for full readiness.](experiments/selective/study.png)

These results apply to a single host, the simulated venue, one fenced session, two instruments with independent limits, and the tested workload. The experiment injects a fixed delay ahead of each OMS-to-venue RPC. The finite deadline counts measure this workload's queueing delays. The bounded model reasons about the stated protocol and its modeled failure schedules, while the process tests exercise concrete C++ schedules.

### Shared desk risk during recovery

Can the replacement admit an NQ buy while the outcome of an ES cancellation is still unknown, when both symbols spend the same risk budget? We added an optional desk cap on the sum of the existing per-instrument reservations. All futures contracts in this experiment consume one unit each. The replacement computes an upper and lower bound from its committed book, including unresolved intents. It admits immediately when the upper bound fits, rejects when the lower bound already exceeds capacity, and otherwise replays uncertain symbols until it can decide. The leader first refreshes the requested instrument. For each other instrument, the upper bound is its full reservation. The lower bound is `max(0, absolute net position − working quantity on the opposite side)`, since unobserved fills could offset that much position. The leader stops fetching histories as soon as the decision is determined. A successful order’s committed intent carries the new reservation. [Protocol and safety argument](experiments/selective/PROTOCOL.md#shared-desk-cap)

**Two indistinguishable outcomes.** The desk buys four ES units and places another four-unit ES buy. A cancellation of the second order loses its reply. In one history the venue canceled it, leaving four units of ES exposure. In the other history it filled just before cancellation, leaving eight units. The original leader dies without seeing the terminal report. At a ten-unit desk limit, a two-unit NQ probe fits in both histories. A three-unit probe requires the missing outcome. With a twelve-unit limit, either probe fits even if the ES order filled.

**Crash and bound checks.** In a separate fault schedule the replacement admitted the two-unit probe and the exchange dropped its acknowledgment. We killed the replacement, restarted the original member from its WAL to reestablish quorum, and asked the next leader to submit a one-unit YM order. It rejected the new order, returned the original NQ order on a same-ID retry, and the exchange oracle counted three unique admissions across all three epochs. Other process tests exercise a rejection using the confirmed floor alone, and an unseen ES sell fill that offsets an existing long and makes a seven-unit probe admissible.

A separate three-instrument test starts with offsetting ES and YM sell fills that the OMS has yet to observe. The first five-unit NQ buy requires only the ES history after refreshing NQ. The second requires YM. Both succeed and the final NQ exposure equals the ten-unit desk cap.

**Matched comparison.** On a single macOS host we ran three randomized blocks per desk cap. Each block crossed the two cancel outcomes, NQ probe sizes of two or three, zero or four missed one-unit base fills, and three policies. We used identical C++ binaries, venue indexes, snapshot page sizes of 32, and 1 ms of added latency per node-to-venue call. Global uses the ordinary full recovery path. Indexed-all recovers both symbols by calling `READY ES` before the NQ submission. Targeted submits NQ directly and consults ES only if the bounds require it. Indexed-all includes one extra client round trip. The timer starts after the harness has identified the replacement and ends when the probe receives its admission or rejection. It includes the indexed-all preparation call and excludes election time. Venue-call counts include the final submit when applicable. The independent proxy reconstructs exposure in venue order, checks each accepted submission against both limits, and verifies request identity on retries. Each denied probe is checked directly at the venue.

Median decision latency (ms) and median node-to-venue calls across 12 probes per cell. The tight-limit three-unit cell includes both admissions and rejections.

| Desk limit | NQ quantity | Global (ms / calls) | Indexed-all (ms / calls) | Targeted (ms / calls) |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 2 | 38.29 / 10 | 20.38 / 5 | 14.24 / 3 |
| 10 | 3 | 33.65 / 9.5 | 18.27 / 4.5 | 15.47 / 4.5 |
| 12 | 2 | 28.94 / 10 | 18.38 / 5 | 11.82 / 3 |
| 12 | 3 | 32.16 / 10 | 22.69 / 5 | 11.03 / 3 |

Among the 42 successful probes per policy, median time to the first successful submission reply after the measurement began was 33.73 ms for global, 20.35 ms for indexed-all, 12.95 ms for targeted.

Across 144 decisions, each policy admitted all 42 safe probes and rejected all six unsafe probes. Of the 42 safe probes under targeted recovery, six waited for an ES lookup. All six were three-unit probes at limit ten in the canceled history. The other 36 safe probes proceeded without consulting ES. Indexed-all requested an ES cut in all 42 safe cases. Global checked the entire book through its ordinary replay and snapshot path. The raw `refreshed_es` field counts only explicit ES cuts. At the tight limit the targeted policy also consulted ES before all six risk rejections. The observable advantage was avoiding unnecessary venue reads when spare capacity covered both outcomes. These measurements describe a single-host simulation with fixed unit weights, two workload instruments, and a dedicated venue session.

[Trial driver and fault schedules](experiments/selective/desk.py) · [Ten-unit desk results](experiments/selective/desk_results.json) · [Twelve-unit desk results](experiments/selective/desk_room_results.json)

## Live demonstration

Run `make dashboard` from the repository root and open [the local dashboard](http://127.0.0.1:8421). The guided incident starts a simulated exchange and three Raft processes. The trader and exchange views show why a missing reply is ambiguous.

1. Submit the ten-unit ES buy and drop its acknowledgment. The trader sees `ERR UNAVAILABLE` while the exchange shows an open order.
2. Stop the leader and fill four units at the exchange. Observe the difference between the venue state and the last state the trader saw.
3. Recover without retrying. Check that the replacement owns the session, returns `OK READY`, and reports four filled units, six working buys, and ten units of reserved exposure.
4. Start a fresh incident for the retry branch. Retry against the stopped leader, then reconnect and resend the original request to the replacement. Check that the venue still records one submission and one fill.

The [one-click demo](http://127.0.0.1:8421/demo) runs the failover automatically. The guided view can export a [JSON recording](experiments/incident_recording.py) with the action sequence, evidence, and outcome checks. Viewing the timeline requires no new trades. Rerunning starts a fresh cluster and compares the outcomes, including gateway takeover, readiness, order state, exposure, and counts of durable submissions and fills. Leader names and elapsed times can vary. The [incident tests](experiments/incident_test.py) check the order, exposure, and recovery milestones. The [dashboard tests](experiments/dashboard_test.py) cover both branches and replay after a restart. The [terminal walkthrough](DEMO.md) also shows how to test stale writes.

## Limitations and conclusion

Each experiment used a single host and a synthetic workload. The archived files span different macOS versions and builds, so comparisons use matched runs within each study. The TCP interface assumes trusted participants. These tests cover process and link failures, leaving host loss, malicious participants, and real exchange integration outside the evaluation. The processes share CPU, storage, and networking. The [VM configuration](Vagrantfile) supports three to ten OMS nodes and a separate exchange VM, but the timing results do not establish multi-host performance. Membership is static, logs retain their full history, and the simulator provides a dedicated session with replay and fencing. The desk model weights every contract equally. Its bounds would need to be rederived for portfolio margin or changing risk weights.

**The recovery milestone depends on the order being placed.** A majority can preserve an intent even while the exchange continues to fill it. Global `READY` establishes a common point at which the OMS has reconciled the book. For an individual order, a conservative exposure bound can sometimes settle the decision sooner. At a ten-unit desk cap, two new units fit whether the unresolved ES order filled or canceled. A third unit makes the outcome decisive. That boundary explains both the latency savings and the cases where the replacement still had to wait.

## Reproduction

Use a C++20 compiler, Make, and Python 3. Run the commands from the repository root. The [test target](Makefile) builds the OMS and requires local TCP sockets. It passed 22 core integration suites, three selective recovery schedules, the shared desk scenarios, four guided incident tests, and three dashboard API tests. The dashboard tests exercise the server and replay logic. They do not automate browser controls.

```sh
make test
```

### Shared desk benchmarks

The two commands below run the matched study at each desk limit.

```sh
python3 -m experiments.selective.desk --blocks 3 --desk-limit 10 --output build/desk_10.json
python3 -m experiments.selective.desk --blocks 3 --desk-limit 12 --output build/desk_12.json
```

### Other benchmarks and charts

The benchmark scripts use Python's standard library. Rendering the charts also requires Matplotlib. These commands run the current build and write new results under `build/`. The archived datasets preserve the measurements from each stage of development.

```sh
make benchmark BENCHMARK_ARGS='--orders 500 --trials 3 --fault-trials 15 --output build/report_results.json'
make benchmark BENCHMARK_ARGS='--include-raft --orders 250 --trials 4 --fault-trials 12 --output build/final_modes_results.json'
python3 experiments/evaluate.py raft-slow-follower --orders 25 --trials 3 --output build/raft_slow_follower.json
python3 experiments/evaluate.py venue-load --orders 250 --rates 100,300,700,1400 --fault-trials 5 --output build/venue_evaluation.json
python3 experiments/evaluate.py raft-failover-load --orders 200 --working-orders 25,250 --rates 200,1400 --trials 10 --output build/raft_failover_load_results.json
python3 experiments/recovery_study.py --blocks 10 --seed 42105 --output build/recovery_study_results.json
python3 experiments/plot_recovery_study.py build/recovery_study_results.json --chart build/recovery_study.png
python3 experiments/partition_study.py --blocks 12 --outage-ms 300 --seed 42106 --output build/partition_study_results.json
python3 experiments/plot_partition_study.py build/partition_study_results.json build/partition_study.png
python3 -m experiments.selective.model --output build/selective_model_results.json
python3 -m experiments.selective.study --blocks 10 --seed 42107 --output build/selective_study_results.json
python3 -m experiments.selective.analyze build/selective_study_results.json --chart build/selective_study.png
```

The [demo guide](DEMO.md) walks through the order lifecycle, the failover demonstration, and how to explain the measurements. The slow-follower command measures one executable. Recreating the historical before-and-after comparisons requires both versions of the executable. The paired commit-announcement driver uses `raft-commit --baseline-binary PATH` and requires `RAFT_STATS` on both builds. [Benchmark driver](experiments/evaluate.py)

### Experiment data

| Data file | Experiment |
| --- | --- |
| [Final four-mode results](experiments/final_modes_results.json) | Three-node Raft comparison, four steady-state and 12 recovery trials per mode |
| [Venue evaluation](experiments/venue_evaluation.json) | Time to safe trading and graded offered load |
| [Fenced Raft failover under load](experiments/raft_failover_load_results.json) | Four load and book-size combinations, ten leader crashes each |
| [Controlled recovery study](experiments/recovery_study_results.json) | Randomized working-order, missed-report, and snapshot-page conditions |
| [Asymmetric partition study](experiments/partition_study_results.json) | Two majority-to-venue connectivity conditions, twelve trials each |
| [Selective recovery study](experiments/selective/study_results.json) | Matched recovery modes, outage fill locality, and venue RPC delay |
| [Desk limit 10](experiments/selective/desk_results.json) and [desk limit 12](experiments/selective/desk_room_results.json) | Shared exposure decisions under three policies |
| [Bounded model](experiments/selective/model_results.json) | State exploration and counterexamples |
| [Commit announcements](experiments/raft_commit_coalescing_results.json) | Matched immediate and coalesced announcements |
| [Healthy follower comparison](experiments/raft_healthy_results.json) | Updated Raft and paired healthy-follower trials |
| [Stalled follower results](experiments/raft_slow_follower_results.json) | Sequential and parallel replication with a stalled follower |
| [Initial Raft results](experiments/raft_results.json) | First four-mode comparison |
| [Primary-backup report results](experiments/report_results.json) | Three-mode evaluation with 15 recovery trials per mode |
| [Initial smoke benchmark](experiments/results.json) | Early three-mode run with one recovery trial per mode |

## Appendix A. Early primary-backup experiments

### Initial baseline method

The experiment ran on one arm64 macOS host using loopback TCP, one simulated exchange, and separate OMS processes and WAL files. WAL-only operation served as the baseline. Each of three steady-state rounds used the same seeded workload in all three modes, with the run order rotated across rounds. Each run submitted 500 orders and generated a mix of full fills, cancellations, partial fills followed by cancellations, and rejections.

Latency is the client-observed round-trip time for `SUBMIT`, `CANCEL`, and `REPORT`. The benchmark reports the median of the three per-run p50 and p99 values for each mode. Throughput is the number of those client operations divided by the time to complete the full workload, which also includes simulator calls that generate fills. The driver keeps one request outstanding at a time.

The failure experiment repeated each recovery scenario 15 times. WAL-only recovery was timed from the start of the process kill through appending an incomplete record, restarting the OMS, and verifying that an order with a lost acknowledgment had been recovered. Replicated recovery was timed from the start of the primary kill through operator-directed promotion, verification of a previously replicated order, and the first successful new submission. Fault injection used real process termination and a TCP proxy that could interrupt the replication link or drop a reply.

### Initial integration tests

| Test suite | Verified behavior |
| --- | --- |
| WAL and exchange recovery | Replays persisted exchange decisions, recovers lost submission and cancellation replies, handles duplicate and out-of-order reports, truncates an incomplete frame, and detects checksum corruption |
| Replication retries and backup replacement | Resumes after a lost replica reply, rejects conflicting log entries, detects an unavailable backup, seeds its replacement, and reconciles after promotion |
| Asynchronous link recovery | Replicates locally acknowledged events after the link returns |
| Primary and backup restart | Restores partial, cancelled, and rejected orders from both WALs and continues processing fills |
| Synchronous failover and rejoin | Withholds success when the link is cut and restores redundancy after promotion |
| Asynchronous failover and rejoin | Recovers an acknowledged order through an identical client retry and restores redundancy |

The initial test run exposed a stale acknowledgment in `SYNC`. After the backup stopped, the primary returned its cached replication position as a successful response. The fix refreshes the backup's live position on explicit synchronization. The regression test verifies that `SYNC` reports the outage and copies the existing log to an empty replacement backup when it becomes available. All six integration suites passed with the fix.

### Initial performance and recovery results

#### Latency and throughput

| Mode | p50 latency (µs) | p99 latency (µs) | Client events per second |
| --- | ---: | ---: | ---: |
| WAL only | 456.5 | 683.1 | 1,779 |
| Synchronous | 681.0 | 861.5 | 1,497 |
| Asynchronous | 416.0 | 717.3 | 2,148 |

Synchronous replication increased p50 by 49.17% and p99 by 26.12% relative to WAL-only operation. Its median throughput was 15.88% lower. Asynchronous p99 was 5.00% above the baseline. Median asynchronous throughput was 20.73% higher than the baseline in this sample. Throughput varied substantially between runs, with the WAL-only trials ranging from 1,551 to 4,041 events per second. These local measurements characterize the tested workload and provide limited evidence about the throughput difference between WAL-only and asynchronous operation.

Each mode processed 3,306 timed client operations across its three runs. All 4,500 final order states matched the simulated exchange. Both replication modes also produced byte-identical primary and backup WALs after synchronization in every steady-state run.

#### Recovery time and consistency

| Scenario | Median (ms) | Observed range (ms) | Trials with an acknowledged order absent before retry |
| --- | ---: | ---: | ---: |
| WAL restart | 9.40 | 5.42–11.92 | — |
| Synchronous promotion | 4.09 | 2.95–4.95 | 0 of 15 |
| Asynchronous promotion | 4.11 | 3.20–8.86 | 15 of 15 |

In all synchronous partition trials, the OMS returned an unavailable response for the test submission and the exchange had no record of it. In all asynchronous partition trials, the OMS acknowledged the test submission and the exchange recorded it. The order was absent from the promoted OMS until the client retried with the original request ID. Each retry recovered the existing exchange order without creating a duplicate. After the replacement backups caught up, all 45 checked order states per replication mode matched the exchange and the promoted primary's WAL matched the replacement backup's WAL in every trial.

### Discussion

The promotion timer ends when the new primary accepts a fresh submission. Resolving an order acknowledged only by the old primary takes an additional client retry with the original request ID. The same retry contract applies when synchronous mode returns an unavailable response after the OMS has journaled the intent.

The recovery measurements assume immediate operator action and use a small log. The performance measurements reflect a single client on loopback. Exploratory runs configured for nine rounds of 1,000 orders stopped on client timeouts. A stack sample during one stall located the primary in the operating system's TCP socket creation call. The reported steady-state numbers come from the completed 500-order runs.

## Appendix B. Three-node Raft experiments

These measurements track changes to the replication algorithm across earlier builds. Each comparison uses its own workload and timing sample.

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
