# Windlet.Telemetry: the rules every change is held to

Windlet.Telemetry keeps a node's latest readings, each device's readings over time and what the jobs write, which are
telemetry and never an event: it consumes its queues bound to Windlet.Api's readings, logs and key uses exchanges and writes the
telemetry store, one document per node and a pulse, the readings history, the logs and agent keys' uses. The kinds of component are
`Windlet.Api/ARCHITECTURE.md`. How a change gets from a requirement to production, for the Windlet repositories together,
is the workspace's lifecycle,
[`Windlet.Api/SDLC.md`](https://git.dotquant.io/amarcode-studios/Windlet.Api/src/branch/main/SDLC.md); these are the rules of this
repository's own that it holds every change to, and what its reviewer reads with it.

## Design rules

- Nothing here is an event or a command: no KurrentDB, no Evento, no queue of a component, no write to the
  Synchroniser's index. What a later decision reads as a fact (a node up or lost) is the market's, decided by its process
  manager; this service only says what the readings are and whether they are current.
- One document per node under the node's id, its latest over the previous; the pulse under `pulse`. The fields are what
  Windlet.Api's `TelemetryDocument` reads (camelCase, the devices one JSON string) and the message is what its
  `RabbitMqReadingsBus.Message` publishes: a change to either is made in both repositories together. The API's own pulse
  on the exchange (`RabbitMqReadingsBus.PulseMessage`, typed `EdgePulse`) is market-pm's: acknowledged, neither kept nor
  dropped, not logged, and left out of what the pulse counts.
- The history (`windlet-readings-history`) and the logs (`windlet-logs`) are data streams whose lifecycle policy and
  template this service puts before its first write, and again after a write the store did not take (every write
  requires the data stream, so a store come back empty refuses it rather than making a plain index): kept 14 and 7
  days at least from when a document is written (a day's index is deleted that long after its rollover), no replica. Their fields are what Windlet.Api's
  get-job-stats and get-job-logs read, and the logs message is what its report-logs publishes: a change to either is made
  in both repositories together. A document is only ever added under its own id (`nodeId:device:ticks`, `order:seq`), so
  one sent twice is kept once within a day's index; across a rollover it lands again, and get-job-logs collapses on `seq`.
- A job's training lines (`windlet-training`, Windlet.Ui#246) are a data stream in the logs' fields, written after the logs land and tried once. Its days are Windlet.Api's platform setting `jobs.training_days`, never an environment value: the edge stamps `trainingDays` on a logs message that holds training lines or the run's end, and a value that differs puts the policy again, for what is already kept too. After a start the stream is kept `TrainingDaysUntilTold` (365, that setting's default, the same number in both repositories) until a message tells; one that tells none (an older edge's) moves nothing.
- Agent keys' uses (`windlet-key-uses`) are a data stream on the same terms, kept 90 days, on their own queue bounded by count, one document per `tenantId:keyId:ticks`. The message is what Windlet.Api's `RabbitMqKeyUseBus.Message` publishes and the fields are what its `ElasticTelemetryReader.TryGetKeyUsesAsync` reads for get-account: a change to either is made in both repositories together. The key's id is a hash of its hash, never the hash.
- The history never holds the latest: it is written once, after the latest lands, and a sample the store does not take is
  let go with its reason. The logs have their own queue, bounded by bytes, so a job's output never holds a reading.
- The pulse is the readers' guard: `caughtUp` only while the queue is drained or nearly (`CAUGHT_UP_BACKLOG`), its consumer
  listening, no reading being tried again, and not every message since the last pulse dropped; false when the queue cannot
  be read. A quiet interval (nothing read) is caught up; one node's readings refused while others are kept is too. A pulse the store does not take is not written, so the last one goes stale. Nothing a reader
  infers from a node's silence may hold while the pulse is stale or behind.
- A message that is not a reading (other than the edge's pulse), or one the store refuses, is dropped with its reason; a store that does not answer is tried again, the consumer
  waiting on it, until the reading lands or the service stops, and a reading not kept is left on the queue. The queue is
  bounded and drops its oldest first, so an outage never loses the newest reading.
- One replica: one consumer keeps a node's readings in the order the edge took them.
- Low-level dependencies sit behind the seams `src/Telemetry` owns (`ITelemetryStore`, `ILogsStore`, `IKeyUsesStore`, `IReadingsBacklog`); the logic
  is tested over fakes of them, never the broker or the store. No secret in any file of the repository.

## Build

- `src/Telemetry` (the reading, the keeping, the pulse) → `src/Host` (the adapters, the host, the settings) →
  `src/Tests` → README.
- A change to the consumer, the store's client or the wire is proven on the workspace testbed too
  (`Windlet.Api/TESTBED.md`).
- A failing count is never reported as passing.

## Logs

- Logs leave the host twice: the console stays one readable line for people (`kubectl logs`, the testbed), and `AddShippedLogs` sends the same lines over OTLP to the log store when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (the IaC sets it, with `OTEL_SERVICE_NAME` and `service.namespace=windlet`); unset, nothing ships. The store's format never touches the console. Lines outlive the pod for 90 days: read them with `get-log-summary` and `list-log-lines`.
