# Windlet.Telemetry

The telemetry of **Windlet**: a node's readings (its driver and devices, as windlet-node's get-hardware-state reports them)
and what its jobs write, which are never an event. Windlet.Api takes the readings on `report-readings` and publishes them
to the `windlet-readings` exchange (fan-out, transient); this service consumes its own queue bound to it
(`windlet-telemetry`, bounded at 10000, the oldest dropped first), keeps each node's latest in its own index
(`windlet-telemetry`) and adds each device's sample to a history (`windlet-readings-history`, 14 days). The API takes a
job's output on `report-logs` and publishes it to the `windlet-logs` exchange; this service's second queue
(`windlet-telemetry-logs`, bounded at 256 MiB, the oldest dropped first) keeps it in `windlet-logs` (7 days). The API
publishes that an agent key was used to the `windlet-key-uses` exchange, at most once for a key in a minute; this service's
third queue (`windlet-telemetry-key-uses`, bounded at 10000, the oldest dropped first) keeps it in `windlet-key-uses` (90
days), which get-account reads, so a key with no use in those days reads as never used. All of it is
on the telemetry store (`telemetry-elasticsearch`, apart from the store of the business read models), never the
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

             and each device's sample ──▶ windlet-readings-history (data stream, 14 days) ──▶ Windlet.Api get-job-stats

node ──report-logs──▶ Windlet.Api ──publish──▶ windlet-logs (fan-out)
                                                    │
                                     windlet-telemetry-logs (queue, 256 MiB, drop-head)
                                                    │
                                            Windlet.Telemetry ──▶ windlet-logs (data stream, 7 days) ──▶ Windlet.Api get-job-logs
                                                    └──▶ its windlet-training/1 lines ──▶ windlet-training (data stream, jobs.training_days) ──▶ Windlet.Api get-job-training

an agent key's use ──▶ Windlet.Api ──publish──▶ windlet-key-uses (fan-out)
                                                    │
                                     windlet-telemetry-key-uses (queue, 10000, drop-head)
                                                    │
                                            Windlet.Telemetry ──▶ windlet-key-uses (data stream, 90 days) ──▶ Windlet.Api get-account
```

## What it keeps

| Document | Id | Fields |
| --- | --- | --- |
| a node's readings | the node's id | `nodeId`, `tenantId`, `node`, `driver`, `devicesJson` (the devices array as one string, stored, not searched), `hostMemoryBytes` (the host memory the node's jobs share, absent when it said none), `build` (the commit the node was built from, absent when it said none), `downloadBytesPerSecond`, `downloadMeasuredAt` and `linkMbps` (its link, Windlet.Ui#64: how fast it downloaded at its speed test when it started and when that ended, and its interface's nominal megabits a second; each absent when it said none), `freeDiskBytes` (the free disk under its data directory, Windlet.Ui#82), `imageBoundBytes` (the largest image it pulls, Windlet.Ui#62) and `imageRoomBytes` (the room left for images past its disk floor, Windlet.Ui#106), each absent when it said none, `jobNetwork` (true when it offers an order a network, Windlet.Ui#104; false when it said none), `jobPort` (true when it offers an order a port, holding its tunnel to the gateway, Windlet.Ui#104; false when it said none), `jobLand` (true when it takes what a job moves into /land as it runs, Windlet.Ui#108; false when it said none), `draining` (true while it drains to upgrade itself, Windlet.Ui#34: the edge places nothing on it; false when it said none), `contract` (the node's contract as the edge read it, Windlet.Ui#34: the API holds a node below the two it serves) and `failedBuild` (the last build its installer put back), `settingsJson` (what it said of the settings its account changes, Windlet.Ui#154, as one string, stored, not searched), each absent when it said none, `receivedAt` (when the edge took them) |
| the pulse | `pulse` | `pulseAt`, `caughtUp` |
| a device's sample (`windlet-readings-history`) | `nodeId:device:ticks` | `@timestamp` (the reading's `receivedAt`), `nodeId`, `device`, `utilisationPct`, `memoryUsedBytes` (total less free), `memoryTotalBytes`, `powerW`, `temperatureC`, `energyJ` (since the driver loaded), each absent where the node could not read it |
| an agent key's use (`windlet-key-uses`, 90 days, at most one for a key in `KeyUseSeconds` of Windlet.Api, Windlet.Ui#135) | `tenantId:keyId:ticks` | `@timestamp`, `tenantId`, `keyId` (a hash of the key's hash) |
| a chunk of a job's output (`windlet-logs`) | `order:seq` | `@timestamp` (when the node read it), `tenantId` (the account that ordered the job), `order`, `seq` (from 0 in the run), `stream` (`out` or `err`), `text` (stored, not searched), `droppedBytes` (dropped from the run before it), `last` |
| a job's training lines (`windlet-training`, kept `jobs.training_days`, told with them, 365 after a start until told, Windlet.Ui#246) | `order:seq` | the fields of a chunk of its output, `text` holding only the chunk's whole `windlet-training/1 ` lines of `out`, at most 4096 characters each; a chunk with none is not kept, except the run's last, so get-job-training knows the run said all it will and what it dropped. A store that takes the logs but not these drops them at once with the reason, never holding the logs behind them |

The history, the logs, the training lines and the keys' uses are data streams: their lifecycle policy (rolled over daily, each day's index deleted
`READINGS_HISTORY_DAYS`, `LOGS_DAYS` or `KEY_USES_DAYS`, or for the training lines Windlet.Api's setting `jobs.training_days`, after its rollover, so a document is kept that many days at least from when it is
written and a day more at most) and their index template (no replica) are put before the first write, and again after a
write the store did not take; every write requires the data stream, so a store come back empty refuses it rather than
making a plain index of it, and the next write puts them again: a store made afresh needs nothing by hand. A document is only ever added under its own
id, so one sent twice is kept once within a day's index; one sent again across a rollover lands in the next index too,
which get-job-logs reads once (it collapses on `seq`) and the stats count twice, a reading among the thousands of a run.

Every reading replaces the node's previous one. The pulse is written on start and every `PULSE_SECONDS`: `caughtUp` is
true while the queue holds at most `CAUGHT_UP_BACKLOG` readings, its consumer is listening, no reading is being tried
again, and messages were not only dropped since the last pulse. A node silent in the readings is silent only while the
pulse is fresh and caught up: the market's process manager never loses a node on a stale pulse (this service or its
store down) or one behind (its queue backed up or unreadable, its consumer gone, a reading being tried again, or every
message since dropped). One node's readings refused while the others' are kept is not behind: that node reads silent.
The history is written once, after the latest lands: a sample the store does not take is let go with its reason, so the
latest readings, which say whether a node is up, never wait on it.

A message that is not a reading, or one the store refuses for the document itself (a 400 naming its parsing, or a
413), is dropped with its reason; a closed index is unavailable, not a refusal. A store that does
not answer is tried again, the consumer waiting on it, until the reading lands or the service stops; a reading not kept
when it stops stays on the queue. A consumer whose channel closes is opened again, the reading in hand cancelled and
awaited first, so it never lands after a later one. The logs are kept the same way on their own queue, so a job's output
never holds a node's readings behind it, and a key's uses on theirs. It runs as one replica: one consumer keeps each node's readings, and each job's
logs, in the order the edge took them.

## Settings

From the environment, `appsettings.json` for the defaults and `appsettings.Development.json` for the testbed's local
placeholders: `BUS_LINK`, `ElasticSearch_Link`, `ElasticSearchUsername`, `ElasticSearchPassword` (the same names as
Windlet.Api's), `READINGS_EXCHANGE` (`windlet-readings`), `QUEUE_NAME` (`windlet-telemetry`), `QUEUE_MAX_LENGTH` (10000),
`PREFETCH` (50), `TELEMETRY_INDEX` (`windlet-telemetry`), `READINGS_HISTORY_STREAM` (`windlet-readings-history`),
`READINGS_HISTORY_DAYS` (14), `LOGS_EXCHANGE` (`windlet-logs`), `LOGS_QUEUE_NAME` (`windlet-telemetry-logs`),
`LOGS_QUEUE_MAX_BYTES` (268435456), `LOGS_STREAM` (`windlet-logs`), `LOGS_DAYS` (7), `TRAINING_STREAM` (`windlet-training`), `KEY_USES_EXCHANGE` (`windlet-key-uses`), `KEY_USES_QUEUE_NAME` (`windlet-telemetry-key-uses`), `KEY_USES_QUEUE_MAX_LENGTH` (10000), `KEY_USES_STREAM` (`windlet-key-uses`), `KEY_USES_DAYS` (90), `PULSE_SECONDS` (10),
`CAUGHT_UP_BACKLOG` (100). `ElasticSearch_Link` is the telemetry store. It refuses to start without the broker and the
store.

## Build and run

```bash
bash scripts/gate.sh
dotnet run --project src/Host
```

`src/Telemetry` is what it does, behind the seams it owns (`ITelemetryStore`, `ILogsStore`, `IKeyUsesStore`, `IReadingsBacklog`); `src/Host`
the adapters (RabbitMQ, Elasticsearch) and the host; `src/Tests` the reading, the keeping and the pulse over fakes of the
seams, and the Elasticsearch adapter against a fake Elasticsearch. The consumer is proven on the workspace testbed
(`Windlet.Api/TESTBED.md`).
