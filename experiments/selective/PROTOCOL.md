# Selective order admission after leader change

## Research question

Can a replacement admit a request for NQ while ES has an unreplayed backlog? Compare the existing global protocol with an opt-in instrument-scoped protocol. The unit of comparison is the first correctly admitted order for each instrument, followed by full recovery of the common workload.

## Scope and safety contract

The cluster and exchange each keep their existing durable logs. One fenced trading session owns the simulated venue. Raft orders OMS intents before venue sends. All client retries use the original ID and arguments. Fill reports can arrive at the exchange throughout recovery. The original selective study used independent per-instrument limits. The optional shared desk cap below adds a decision across instruments.

For each newly accepted submission, the venue must recognize the submitting owner and term, the command and its risk reservation must have been committed by a quorum, and the instrument must satisfy its configured exposure limit at acceptance. Check venue effects in venue order. Treat an OMS timeout as an unknown outcome. Replaying a submission, cancel, or fill must preserve the unique effect of its original request ID. Global readiness covers all instruments. Scoped readiness covers the requested symbol.

The existing risk measure is the absolute filled position plus working buy and sell quantities. A fill of size d changes absolute net position by at most d and removes d from the working quantity. A cancellation only releases working quantity at the terminal report. Thus fills arriving after a verified cut cannot increase this upper bound, provided every outstanding order is reserved, unresolved submissions retain their full reservation, and old owners cannot introduce unaccounted orders. This permits admission from a verified finite prefix while the venue keeps producing fills. Position freshness is defined through that cut.

## Candidate protocol

1. Establish current-term quorum authority and claim the venue session. The exchange checks the durable owner on every business write, including delayed ones.
2. Select a finite venue watermark. Obtain every event for the target instrument after its last verified cursor through that watermark, including submissions and reports for orders that have already terminated. The existing global feed can supply the same events by scanning and filtering all instruments.
3. Validate the result against the venue contract below. Commit missing reports idempotently and resolve outstanding intents for that instrument using their original identities. Keep the verified instrument cursor in memory for the term. A subsequent leader starts from the durable global cursor and skips effects that are already durable. Only global recovery commits the global cursor.
4. Check the per-instrument exposure, commit the new intent, and use the fenced path to send it. The serialized OMS client listener and Raft proposal ordering prevent concurrent commands from spending the same reservation. Existing Raft and venue logs retain the information needed to resume after failure.

## Venue and node interfaces

`INSTRUMENT_CUT <instrument> <after>` returns the current global watermark and the count of that instrument's events strictly after the supplied cursor. `INSTRUMENT_EVENTS <instrument> <after> <through>` returns up to 32 ordered pairs of global position and event through a fixed inclusive watermark. A node checks that page lengths match the cut count, positions advance through the cut, and every event belongs to the requested instrument. It applies the existing order- and execution-sequence checks to reports. The index is built from the exchange feed when the exchange publishes events or reopens its WAL.

The study assumes the simulator is trusted to return the complete ordered subsequence. Its event count and pages express a completeness guarantee over a stable prefix through the selected watermark. Index lookups and 32-event pages add venue-side work and memory. Both benchmark modes run the same exchange binary and pay the cost of maintaining the index.

Enable the candidate with `--selective-recovery on` on the three Raft nodes in a fenced deployment. `SUBMIT`, `READY <instrument>`, and `RISK <instrument>` use the per-instrument cut. Unqualified `READY`, `GET`, `CANCEL`, and explicit `RECONCILE` enter the global recovery path when the term needs it. The default flag value is `off`.

## Two histories for the same empty working-order snapshot

The exchange accepts a two-unit NQ buy and the acknowledgment is lost. In one history the order fills entirely before takeover. In another a committed cancel succeeds before any fill. Both working-order snapshots are empty. With a three-unit exposure limit, a fresh two-unit NQ buy would take exposure to four in the first history and two in the second. A filter over open orders alone cannot justify accepting the request. The replacement can conservatively reserve unresolved intents or obtain the terminal history to decide accurately.

## Progress and evidence

Progress assumes a stable quorum, reachable venue, responses to retransmissions, and scheduling of requests for each instrument. Every captured cut contains a finite number of events. Once the venue resolves pending IDs and the client gets a turn, the node can reach a finite admission or risk rejection even if later fills keep arriving. The single listener can still delay an instrument behind an expensive request. The experiment reports misses of a 250 ms first-admission deadline as a finite-horizon measure.

The model abstracts a quorum-backed intent as an atomic transition and uses one historical order per instrument, a new NQ request, and three ownership epochs. It enumerates state and message schedules within those bounds, and produces replayable traces for four deliberately weakened rules. It also checks quiescent decisions after pending orders resolve for every combination of historical phases. The real-process tests exercise the terminal histories, lost submission and cancellation replies, delayed stale writes, exchange restart, replacement crash between pages, and a same-instrument fill after a cut. The venue proxy independently reconstructs exposure and checks it at each accepted submission, including those with a lost response.

[Raft paper](https://raft.github.io/raft.pdf) · [Chubby fencing sequencers](https://www.usenix.org/legacy/event/osdi06/tech/full_papers/burrows/burrows_html/)

## Shared desk cap

For the fenced single-desk deployment, configure the same positive `--risk-max-desk-exposure` on every member. Each contract costs one unit. Sum reservations across instruments, taking the absolute net position separately for each. This definition permits offsets within one instrument and charges independent positions across different instruments.

For symbol i with signed known position p, working buys b, and working sells s, its upper bound is U = |p| + b + s. Its eventual position from the already admitted orders lies in [p − s, p + b]. Its lower bound L is the distance from that interval to zero. L is a lower bound on total reservation because working quantity is nonnegative. This matters for a long position with a pending sell order. An unobserved sell fill can reduce the known long position. Using |p| alone as a floor could cause a false rejection.

The candidate refreshes the requested symbol first and uses its reservation at the verified cut. For every other symbol it starts with [L, U]. If the new quantity fits with every upper bound, it commits immediately. If it exceeds capacity even using all remaining lower bounds, it rejects. Otherwise it refreshes one uncertain symbol in deterministic symbol order, replaces that interval with its verified reservation, and repeats. Each lookup is bounded by a finite venue cut. A venue communication failure leaves the request unsuccessful. The rule can conservatively reject based on the cuts it has checked if further fills occur during admission.

Safety follows from quorum-before-send, one serialized admission path, and session fencing. Every unresolved submission consumes its full remaining quantity in the replicated book. Order fills can only decrease or preserve that symbol's upper bound and cancel requests release quantity only on confirmation. Consequently upper bounds captured at different points still bound the sum at the venue when it accepts the new order. Refreshing another symbol can tighten a bound without spending capacity. The successful new intent consumes its quantity before the trading RPC. A replacement can discard all volatile cursors and reconstruct that reservation after an accepted submission loses its reply. These arguments assume trusted complete venue history, a dedicated fenced session, fixed consistent limits, and all orders entering through the OMS. The research baseline that refreshes every instrument uses the same indexed cuts and pages as the candidate.

See [shared desk trials](../../REPORT.md#shared-desk-risk-during-recovery) for the fault schedules, decision results, and measurement boundaries.
