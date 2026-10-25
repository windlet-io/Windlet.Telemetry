# Windlet.Telemetry: the rules every change is held to

Windlet.Telemetry keeps a node's latest readings, which are telemetry and never an event: it consumes its queue bound to
Windlet.Api's readings exchange and writes its own index, one document per node and a pulse. The kinds of component are
`Windlet.Api/ARCHITECTURE.md`. How a change gets from a requirement to production, for the Windlet repositories together,
is the workspace's lifecycle,
[`Windlet.Api/SDLC.md`](https://github.com/Amarcode-Studios/Windlet.Api/blob/main/SDLC.md); these are the rules of this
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
- The pulse is the readers' guard: `caughtUp` only while the queue is drained or nearly (`CAUGHT_UP_BACKLOG`), its consumer
  listening, no reading being tried again, and not every message since the last pulse dropped; false when the queue cannot
  be read. A quiet interval (nothing read) is caught up; one node's readings refused while others are kept is too. A pulse the store does not take is not written, so the last one goes stale. Nothing a reader
  infers from a node's silence may hold while the pulse is stale or behind.
- A message that is not a reading (other than the edge's pulse), or one the store refuses, is dropped with its reason; a store that does not answer is tried again, the consumer
  waiting on it, until the reading lands or the service stops, and a reading not kept is left on the queue. The queue is
  bounded and drops its oldest first, so an outage never loses the newest reading.
- One replica: one consumer keeps a node's readings in the order the edge took them.
- Low-level dependencies sit behind the seams `src/Telemetry` owns (`ITelemetryStore`, `IReadingsBacklog`); the logic
  is tested over fakes of them, never the broker or the store. No secret in any file of the repository.

## Build

- `src/Telemetry` (the reading, the keeping, the pulse) → `src/Host` (the adapters, the host, the settings) →
  `src/Tests` → README.
- A change to the consumer, the store's client or the wire is proven on the workspace testbed too
  (`Windlet.Api/TESTBED.md`).
- A failing count is never reported as passing.
