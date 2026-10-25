# Windlet.Telemetry

The telemetry of **Windlet**: a node's readings (its driver and devices, as best-peer's get-hardware-state reports them),
which are never an event. Windlet.Api takes them on `report-readings` and publishes them to the `windlet-readings`
exchange (fan-out, transient); this service consumes its own queue bound to it (`windlet-telemetry`, bounded at 10000,
the oldest dropped first) and keeps each node's latest in its own Elasticsearch index (`windlet-telemetry`), never the
Synchroniser's. Windlet.Api joins them into get-nodes, get-node, get-menu and get-market-board. The API's own pulse on
the exchange (`EdgePulse`, told apart by its message type) is acknowledged and kept nowhere: it is for market-pm, which
binds a queue of its own to the same exchange.

```text
node ──report-readings──▶ Windlet.Api ──publish──▶ windlet-readings (fan-out)
                                                        │
                                              windlet-telemetry (queue, drop-head)
                                                        │
                                                Windlet.Telemetry ──▶ windlet-telemetry (index)
                                                                         │  one document per node, id = node id
                                                                         │  "pulse": { pulseAt, caughtUp }
                                                                         ▼
                                                    Windlet.Api (reads) ──▶ market-pm (get-market-board)
```

## What it keeps

| Document | Id | Fields |
| --- | --- | --- |
| a node's readings | the node's id | `nodeId`, `tenantId`, `node`, `driver`, `devicesJson` (the devices array as one string, stored, not searched), `hostMemoryBytes` (the host memory the node gives each job, absent when it said none), `receivedAt` (when the edge took them) |
| the pulse | `pulse` | `pulseAt`, `caughtUp` |

Every reading replaces the node's previous one. The pulse is written on start and every `PULSE_SECONDS`: `caughtUp` is
true while the queue holds at most `CAUGHT_UP_BACKLOG` readings, its consumer is listening, no reading is being tried
again, and messages were not only dropped since the last pulse. A node silent in the readings is silent only while the
pulse is fresh and caught up: the market's process manager never loses a node on a stale pulse (this service or its
store down) or one behind (its queue backed up or unreadable, its consumer gone, a reading being tried again, or every
message since dropped). One node's readings refused while the others' are kept is not behind: that node reads silent.

A message that is not a reading, or one the store refuses for the document itself (a 400 naming its parsing, or a
413), is dropped with its reason; a closed index is unavailable, not a refusal. A store that does
not answer is tried again, the consumer waiting on it, until the reading lands or the service stops; a reading not kept
when it stops stays on the queue. A consumer whose channel closes is opened again, the reading in hand cancelled and
awaited first, so it never lands after a later one. It runs
as one replica: one consumer keeps each node's readings in the order the edge took them.

## Settings

From the environment, `appsettings.json` for the defaults and `appsettings.Development.json` for the testbed's local
placeholders: `BUS_LINK`, `ElasticSearch_Link`, `ElasticSearchUsername`, `ElasticSearchPassword` (the same names as
Windlet.Api's), `READINGS_EXCHANGE` (`windlet-readings`), `QUEUE_NAME` (`windlet-telemetry`), `QUEUE_MAX_LENGTH` (10000),
`PREFETCH` (50), `TELEMETRY_INDEX` (`windlet-telemetry`), `PULSE_SECONDS` (10), `CAUGHT_UP_BACKLOG` (100). It refuses to
start without the broker and the store.

## Build and run

```bash
bash scripts/gate.sh
dotnet run --project src/Host
```

`src/Telemetry` is what it does, behind the two seams it owns (`ITelemetryStore`, `IReadingsBacklog`); `src/Host` the
adapters (RabbitMQ, Elasticsearch) and the host; `src/Tests` the reading, the keeping and the pulse over fakes of the
seams, and the Elasticsearch adapter against a fake Elasticsearch. The consumer is proven on the workspace testbed
(`Windlet.Api/TESTBED.md`).
