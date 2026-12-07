# CLAUDE.md

How Windlet is built and shipped is [`Windlet.Api/SDLC.md`](https://git.dotquant.io/amarcode-studios/Windlet.Api/src/branch/main/SDLC.md), the one lifecycle of the
Windlet repositories, with the local testbed `Windlet.Api/TESTBED.md` and the kinds of component in
`Windlet.Api/ARCHITECTURE.md`; this repository's own rules are
[`.github/instructions/general.instructions.md`](.github/instructions/general.instructions.md). Read them before changing anything, and keep them the current rule when a change moves the process. What the service is and how to
run it is [`README.md`](README.md). In short:

- Every change is made on `main`, one commit per piece of work, the subject one plain sentence saying what changed and
  why, with no type prefix; the one prefix is `Review:` on a commit that answers the review. Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. No branch,
  no pull request. Open work is an issue in Windlet.Ui on git.dotquant.io (worked with
  `python C:/code/deploy-local/forgejo_issue.py --repo Windlet.Ui`, Windlet.Api/SDLC.md section 1), never a plan
  file or a `TODO`.
- Three gates before every push, in this order: the local gate, `scripts/gate.ps1` (or `scripts/gate.sh`), builds and
  tests in Release and must end in `GATE GREEN`; the testbed's lanes for this repository (`Windlet.Api/TESTBED.md`);
  then the review, `/windlet-review`, every finding fixed on `main` with a test or set aside with its reason. The gates
  run again on the head that is pushed.
- Telemetry is never an event: this service reads the readings, logs and key uses exchanges and writes the telemetry store (the
  latest readings, the readings history, the logs, agent keys' uses), nothing else. No KurrentDB, no command, never the Synchroniser's
  index. The wire it reads is Windlet.Api's `RabbitMqReadingsBus.Message`, its report-logs message and `RabbitMqKeyUseBus.Message`; the documents it
  writes are what Windlet.Api's `TelemetryDocument`, get-job-stats, get-job-logs and get-account read. A change to either moves both
  repositories.
- What it does lives in `src/Telemetry` behind the seams it owns (`ITelemetryStore`, `ILogsStore`, `IKeyUsesStore`, `IReadingsBacklog`), tested over
  fakes; the adapters in `src/Host` stay thin, the Elasticsearch one tested against a fake Elasticsearch, the consumer
  proven on the testbed.
- No secret in any file: the host reads the environment, and `appsettings.Development.json` holds only the testbed's
  local placeholders. No release and no version bump unasked.
