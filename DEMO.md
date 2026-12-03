# OMS Demo and Presentation Guide

The demo follows an order from submission through a partial fill, then recovers a second order after the leader crashes with its exchange acknowledgment missing. The replacement claims the venue session, replays the missing fill, verifies its open orders, and resumes trading with the reconstructed exposure.

## Build and verify

Run these commands from the repository root. The tests start temporary local processes and choose their own ports.

```sh
make
make test
```

The 19 integration suites and three selective-recovery fault schedules cover WAL corruption and recovery, both primary-backup modes, Raft failover and partitions, venue replay and snapshots, stale gateway writes, and pre-trade risk. The automated venue recovery case also tests asynchronous promotion when the replacement has no local record of the order.

## Start a fenced Raft cluster

Use a fresh WAL directory for each presentation. Run the setup below in four terminals from the repository root. Keep each process in its terminal so you can stop and restart a specific node during the demo.

```sh
mkdir -p build/presentation

# Terminal 1
build/oms exchange --listen 127.0.0.1:27101 \
  --wal build/presentation/exchange.wal --gateway-session desk

# Terminal 2
build/oms node --listen 127.0.0.1:27111 --wal build/presentation/alpha.wal \
  --exchange 127.0.0.1:27101 --gateway-session desk \
  --raft-id alpha --raft-listen 127.0.0.1:27211 \
  --raft-peers bravo@127.0.0.1:27212,charlie@127.0.0.1:27213

# Terminal 3
build/oms node --listen 127.0.0.1:27112 --wal build/presentation/bravo.wal \
  --exchange 127.0.0.1:27101 --gateway-session desk \
  --raft-id bravo --raft-listen 127.0.0.1:27212 \
  --raft-peers alpha@127.0.0.1:27211,charlie@127.0.0.1:27213

# Terminal 4
build/oms node --listen 127.0.0.1:27113 --wal build/presentation/charlie.wal \
  --exchange 127.0.0.1:27101 --gateway-session desk \
  --raft-id charlie --raft-listen 127.0.0.1:27213 \
  --raft-peers alpha@127.0.0.1:27211,bravo@127.0.0.1:27212
```

In a fifth terminal running Bash or Zsh, define a command that shows the role at each client port.

```sh
show_cluster() {
  for port in 27111 27112 27113; do
    printf '%s ' "$port"
    build/oms rpc "127.0.0.1:$port" STATUS
  done
}
show_cluster
```

Rerun `show_cluster` until a node reports `LEADER`. The output displays the role, term, leader ID, committed index, and last log index. Set `leader` to the elected node's **client port**. The example below assumes the election chose alpha.

```sh
exchange=127.0.0.1:27101
leader=127.0.0.1:27111
build/oms rpc "$leader" STATUS
build/oms rpc "$leader" READY
```

`READY` returns `OK READY` after the leader claims the gateway and reconciles venue state.

## Show order states and exposure

Submit a 10-unit buy, fill four units at the venue, then have the OMS replay the report.

```sh
build/oms rpc "$leader" SUBMIT demo-new ordinary 10 ES BUY 100
build/oms rpc "$exchange" FILL demo-fill ordinary 4
build/oms rpc "$leader" RECONCILE
build/oms rpc "$leader" GET ordinary
build/oms rpc "$leader" RISK ES
```

The order reports `OK ordinary PARTIAL 4 10 2`. Risk reports `OK RISK ES 4 6 0 10`, meaning 4 net filled units, 6 working buy units, 0 working sell units, and 10 reserved exposure units. Cancel the remainder and verify that the fill remains in the position.

```sh
build/oms rpc "$leader" CANCEL demo-cancel ordinary
build/oms rpc "$leader" RISK ES
```

The cancel returns `OK ordinary CANCELLED 4 10 3`. Risk now reports `OK RISK ES 4 0 0 4`.

Try an order above the default quantity limit and check the venue.

```sh
build/oms rpc "$leader" SUBMIT demo-large size-check 1001 ES BUY 100
build/oms rpc "$exchange" GET size-check
```

Expect `ERR RISK_QUANTITY` from the OMS and `ERR UNKNOWN_ORDER` from the venue. These expected errors return a nonzero shell status.

## Recover a fill after leader failure

Save the old term and member ID. Tell the venue to commit the next submission and drop its reply.

```bash
read -r rpc_status rpc_type old_role old_term old_member old_commit old_tail \
  <<< "$(build/oms rpc "$leader" STATUS)"
build/oms rpc "$exchange" DROP_NEXT SUBMIT
build/oms rpc "$leader" SUBMIT demo-loss orphan 10 NQ BUY 100
build/oms rpc "$exchange" GET orphan
```

The client sees `ERR UNAVAILABLE`, while the venue reports `OK orphan OPEN 0 10 1`. Stop the leader in its terminal with **Ctrl-C**. Fill the order at the venue before sending a business command to the replacement.

```sh
build/oms rpc "$exchange" FILL demo-orphan-fill orphan 4
show_cluster
```

Wait for a different member to report `LEADER` in a higher term. Set `replacement` to its actual client endpoint. The example below assumes bravo took over.

```sh
replacement=127.0.0.1:27112
build/oms rpc "$replacement" READY
build/oms rpc "$replacement" GET orphan
build/oms rpc "$replacement" RISK NQ
build/oms rpc "$exchange" STATUS
```

Expect `OK READY`, `OK orphan PARTIAL 4 10 2`, `OK RISK NQ 4 6 0 10`, and `OK EXCHANGE 2 5`. The two orders are `ordinary` and `orphan`. The five exchange requests are the two submissions, two fills, and one cancellation. The client has never retried `demo-loss`.

Replay a gateway write carrying the old term and owner, then submit through the replacement.

```sh
build/oms rpc "$exchange" FENCED desk "$old_term" "$old_member" \
  SUBMIT demo-stale stale-order 1 NQ BUY 100
build/oms rpc "$replacement" SUBMIT demo-resume fresh 1 NQ SELL 100
```

Expect `ERR STALE_GATEWAY` for the old write and `OK fresh OPEN 0 1 1` from the new leader. Restart the stopped process with its original command and WAL. Poll `INSPECT` at its original client endpoint to watch it catch up.

```sh
build/oms rpc "$leader" INSPECT orphan
```

The rejoined process eventually returns `OK orphan PARTIAL 4 10 2`. The automated fencing test also keeps the former leader running through a partition and verifies that the stale write fails after the exchange restarts.

## Reproduce and present the results

```sh
make benchmark BENCHMARK_ARGS='--include-raft --orders 250 --trials 4 --fault-trials 12 --output build/final_modes_results.json'
python3 experiments/evaluate.py venue-load --orders 250 --rates 100,300,700,1400 \
  --fault-trials 5 --output build/venue_evaluation.json
```

Use the [technical report](REPORT.md) for the figures and the explanations of what each timer measures.

- **Architecture.** Show where the OMS persists an intent, sends it to the venue, and commits the reply. Explain which records a client success depends on in each replication mode.
- **Failure recovery.** Show the missing acknowledgment, the fill at the venue, and the recovered position. Distinguish the time to observe a Raft leader from the time to a successful `READY` response.
- **Performance.** Use the final four-mode comparison for healthy, single-client traffic. Use the fixed-arrival-rate experiment to show how the queue grows at higher offered rates. State that these measurements came from a single host and a simulated venue.

The runnable harness and results are linked from the [README](README.md#tests-and-benchmark).

## Browser dashboard

Run `python3 -m experiments.incident_test` after `make` to exercise the guided incident without a browser. The controller in [experiments/incident.py](experiments/incident.py) can pause after the venue fills four units and resume with either `READY` or a retry of the original submission. The test checks both paths and verifies the venue feed has one submission, its opening report, and exactly one fill report.

Run `make dashboard` and open http://127.0.0.1:8421. Select **Start incident**, place the order with the dropped acknowledgment, stop the original leader, and fill four units at the exchange. The trader sees **Status unknown** while the exchange shows the fill. Refresh the page during the outage to reconnect to the same session.

Choose **Recover without retry** or **Retry original order**. The final trader and exchange views agree on 4 filled and 6 working. Expand **Why is trading ready?** to see the observed election, venue claim, RPC evidence, and risk check. Select an earlier timeline event to inspect what was known at that point, then use **Back to live**. **Close incident** stops the lab and leaves the timeline visible in the page.

Select **One-click demo** in the navigation to run the automated presentation. After it completes, select an event to inspect the order and cluster at that point. Stop the dashboard with Ctrl-C.

### Save and rerun an incident

1. Select **Download recording** to save the scenario, ordered actions, observed events, and final assertions as a versioned JSON file.
2. Select **View recording** and choose the file. The page reads it locally and uses the same timeline and order views. This also works for a recording saved before a dashboard restart. Partial and failed recordings remain inspectable.
3. Close any live incident, open a complete recording, and select **Rerun on fresh cluster**. The rerun waits for the same observed conditions before each action and cleans up its processes when done. A different elected node or timing is fine. The comparison checks the lost reply, higher-term replacement, venue takeover, READY, order state, reserved exposure, and the durable submit and fill counts.
4. Use **View original** to revisit the input and **Download recording** on the result to save the new trace. A mismatch shows the first differing assertion with its expected and observed values.

### Guided incident API

The guided session runs in the dashboard server. A client can disconnect and use `GET /api/incidents` to rediscover the active incident while the server is running. One guided session or one one-click demo can use the lab slot at a time.

| Request | Use |
| --- | --- |
| `POST /api/incidents` with `{}` | Create a session and start the cluster. A conflict includes the active session ID when a guided session already exists. |
| `GET /api/incidents/{id}?after=0` | Read the phase, allowed actions and their arguments, and events after the given sequence. Use the last observed sequence as the next cursor. |
| `POST /api/incidents/{id}/actions` | Send an object such as `{"id":"place-1","action":"submit_with_lost_ack"}`. Poll for `action_finished` or resend the same object to retrieve the current outcome. |
| `POST /api/incidents/{id}/close` with `{}` | Close the cluster after any running action finishes. The trace remains readable until server shutdown. |
| `GET /api/incidents/{id}/recording` | Export the current trace and replay inputs. |
| `POST /api/incidents/rerun` with a recording | Validate a complete recording and start a fresh replay session. |
| `GET /api/incidents/{id}/source` | Read the input recording for a rerun. |

Send JSON writes with `Content-Type: application/json` and `Origin: http://127.0.0.1:8421`. A caller should use a new action ID for each new operator action. To retry the trading request, use `retry_original_submission` with `"args":{"reconnect":false}` for the stopped original endpoint, or `"args":{"reconnect":true}` once the venue fill is confirmed. The trading request ID stays the same across both retries.

The event journal records observation times in elapsed monotonic nanoseconds from session creation. For readiness it records the higher-term leader, first successful venue claim in that term, replay and snapshot RPCs, the `READY` response, and the order and risk checks. Reading the journal sends zero OMS or exchange commands.
