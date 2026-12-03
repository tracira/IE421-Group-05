# Trading incident simulator implementation plan

## What the presenter should be able to do

Open the dashboard, place a 10-unit ES buy with a lost acknowledgement, kill the leader, fill four units at the exchange, reconnect to the replacement, and inspect why trading is safe again. At the end, the trader and venue agree on one order with four filled and six working. The presenter can export the incident, inspect it offline, and rerun the same actions on a fresh cluster.

Build the guided incident and replay first. A free-form trader blotter and a three-host deployment are follow-on releases. The first release uses the existing simulator, three local Raft processes, one active incident, and the dashboard's existing Python server and browser JavaScript.

## Starting points

| Existing code | How to use it |
| --- | --- |
| [Dashboard server](../experiments/dashboard.py) and [page](index.html) | Keep the one-click demo usable throughout. Today a single POST owns the cluster lifetime and streams NDJSON to one browser. Interactive mode needs a session that survives a browser disconnect. |
| [Evaluation harness](../experiments/evaluate.py) | Reuse `Lab`, `raft_addresses`, `start_raft_node`, `raft_leader`, `link_to`, and `venue_fill`. The existing `raft_venue_recovery_scenario` supplies the reference commands and assertions. Preserve its observer and benchmark return values for existing callers. |
| [Partition experiment](../experiments/partition_study.py) | Reuse the pattern for observing a successful `GATEWAY_CLAIM` at a venue link. Capture the replacement's term and owner. |
| [Demo guide](../DEMO.md) and [protocol reference](../README.md) | Use actual command replies as the contract for order state, risk, and readiness. `READY` can initiate reconciliation. A background UI refresh must never send it. |

## Milestone 1 — A controllable incident without a browser

1. Add an incident controller alongside the Python harness. It owns a lab context, each process handle, the logical identities of the order and requests, and the current phase. Give it methods for start, submit with lost ack, stop original leader, fill four, recover, retry original submission, and close. Resolve old and replacement leaders by role and term at execution time.
2. Drive those methods from a short headless test. First run the no-retry path from the existing demo. Then run a separate same-ID retry path. Keep the original request ID **and its arguments** through a retry. Verify final state from both the OMS and venue because a duplicate submission may return an earlier receipt.
3. For the retry-during-outage variant, retry against the known stopped endpoint for a reproducible connection failure. Then reconnect and retry the same request on the replacement. Record which endpoint received each attempt. A business command on the replacement can itself start recovery, so capture recovery evidence around that command too.
4. Close only the processes belonging to the incident on finish, abort, startup failure, or server shutdown. Use a new temporary WAL directory on each live run.

**Acceptance.** The client gets `ERR UNAVAILABLE` on the first submit while exchange `GET` shows the order open. Before any business RPC to the replacement, exchange `GET` shows four filled. At the end, OMS `GET` reports `PARTIAL 4 10 2`, `RISK ES` reports `4 6 0 10`, and the venue feed contains one accepted order and one fill. Aborting halfway allows the next run to start cleanly.

## Milestone 2 — Session API and evidence

1. Separate the HTTP connection from the incident owner. Serialize operator commands per incident, including concurrent requests from two tabs. Use a caller-supplied action ID. Repeating an identical action ID returns the original outcome or its in-progress status. Reject reuse with different arguments. Keep action IDs separate from trading request IDs so the operator can deliberately retry the same trade.
2. Start with these endpoints. Keep the existing loopback binding and same-origin mutation check.

   | Endpoint | Contract |
   | --- | --- |
   | `POST /api/incidents` | Start a fresh incident or return a conflict identifying the active incident. |
   | `POST /api/incidents/{id}/actions` | Accept a named, phase-validated action and typed arguments. Return its action ID and status. |
   | `GET /api/incidents/{id}?after=N` | Return phase, allowed actions, and events with sequence numbers greater than N. A new tab can request the full history. |
   | `POST /api/incidents/{id}/close` | Stop the lab, preserve the trace for export, and release the active slot. Repeated close is safe. |

3. Append immutable events with a sequence number, elapsed monotonic time, source (trader, venue, cluster, or controller), action ID where applicable, event type, and evidence. Include order ID, request ID, term, member, and raw RPC result when relevant. Poll the stored journal from the browser. Reading history must not advance the simulation.
4. For the readiness explanation, capture the first observed higher-term leader, successful gateway claim, venue replay and snapshot replies, successful readiness response, and the subsequent order and risk checks. Use the venue-link observer for exchanges on the wire. If using `PROFILE READY`, call it in place of the intended recovery command. A second invocation can report zero work. Label observation times and stage durations separately.

**Acceptance.** Refreshing the page or opening a second tab resumes the same incident. A double-click issues one fault. An out-of-phase fill returns a conflict without changing the venue. Polling the event endpoint during an outage leaves trading state unchanged. A failed command has a visible outcome and the operator can still close the incident.

## Milestone 3 — The 90-second interactive demo

1. Keep the existing one-click path and add a guided mode with a single suggested next action. Use the actions and allowed transitions returned by the server. Show the active term and the last action result.
2. Put **Trader view** and **Exchange view** side by side. Build trader state only from client-visible replies and explicit reconnect queries. Build venue state from venue observations. After the lost acknowledgement the trader sees “Status unknown” while the exchange sees “Open, 10 working.” After the fill the venue shows “4 filled, 6 working” and the disconnected trader still sees the last known state.
3. Make a timeline event select the state as of that sequence. Keep operator controls attached to the live head and clearly label a historical view. Make **Why is trading ready?** open the observed evidence from milestone 2. Show time to observed election and time to successful readiness from the same crash timestamp. In manual mode, label elapsed times as including presenter pauses.
4. Offer “Recover without retry” and “Retry original order” as two branches. Show one row for the order and a separate list of attempts. End with a visible comparison of venue and OMS quantities.

**Acceptance.** A teammate can run both branches using only the browser, explain why the trader temporarily sees less than the exchange, and identify the event that established readiness. Keyboard navigation, refresh during the outage, and selecting an older event all work.

## Milestone 4 — Save, inspect, and rerun

1. Export one versioned JSON document. Include scenario name, starting parameters, build revision and working-tree modification indicator when available, ordered operator actions, logical triggers, observed event journal, and final assertions. Keep dynamic ports and process IDs out of replay inputs. Include enough recorded state to render after processes exit.
2. Implement **View recording** first. Import and validate the format, render the same timeline with the same state reducer, and disable live controls. Opening a recording starts zero processes. Mark failed or partial recordings visibly and preserve the last observed event.
3. Implement **Rerun on fresh cluster** for the guided branches. Interpret only the supported action vocabulary. Example triggers include “original submit returned unavailable and venue confirms accepted” and “four-unit fill observed before first replacement business RPC.” Give every wait a timeout that reports its unmet condition. Never use presentation delays as synchronization.
4. Compare semantic outcomes across runs: lost reply, higher-term replacement, gateway takeover, final order and exposure, and count of durable venue effects. Record actual timings for each run. Different leaders, terms, timings, and interleavings of independent observations are valid. If an assertion fails, surface the first divergence and retain both traces.

**Acceptance.** Export a live incident, close the server, and inspect the recording after restart. Rerun it three times without hand edits and obtain the expected business outcomes each time. A malformed import or unsupported action fails validation before a cluster starts. A deliberately failed final assertion identifies the mismatch.

## Release checks

- Run `make test` and the existing `make dashboard` one-click demo. Add targeted controller, API, and replay regression tests to the normal test entry point as each milestone lands.
- Exercise the full sequence with and without retry. Verify one durable submit and one fill independently from the exchange before any extra demo order is placed.
- Test duplicate and concurrent operator actions, refresh mid-run, close mid-run, a timed-out step, and two consecutive incidents. Verify that only the intended lab processes are alive during each test.
- Update the dashboard section of [DEMO.md](../DEMO.md) with the live walkthrough, recording playback, and a short explanation of what the trader can know at each step.

## Follow-on releases

**Trader blotter.** Add arbitrary validated orders, cancel, disconnect, reconnect, and an attempt history per order. Persist the client request envelope before dispatch so a refresh after an ambiguous response preserves the retry identity. Add a scenario with a lost cancel reply and a racing fill. Verify risk remains reserved for unresolved working quantity and the eventual venue outcome is applied exactly once.

**Three-host deployment.** Once the local scenario is repeatable, parameterize the harness with node and venue endpoints and independent WAL paths. Deploy each Raft member on a different host and place the venue and client outside the failed member's failure domain. Run the same workload for process termination, host loss, and peer isolation with venue access preserved. Measure crash-to-election and crash-to-readiness from one observer's monotonic clock. Accept the milestone when a replacement on another host completes the same business assertions and the saved trace identifies the injected fault.
