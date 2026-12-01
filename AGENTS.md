# AGENTS.md

## Project
Small async job runner for small projects. `core` has zero runtime dependencies (only jspecify);
storage backends are separate modules: `inmemory`, `jdbc` (Postgres, SQLite), `mongo`.
Every backend must pass the contract tests in `storage-tck`.

Keep it simple: prefer the smallest change that solves the problem. Avoid new SPI methods,
new options or new background threads unless clearly necessary.

## Build
- Full build: `./mvnw -o verify` (offline; embedded Postgres/Mongo run in tests)
- Format before building: `./mvnw -o spotless:apply`. Spotless is enforced.
- Single module: `./mvnw -o verify -pl slim-job-runner-core`. Use `-am` when a change
  touches core or storage-tck.
- After changing core or storage-tck, rebuild them before testing a store module on its own:
  `./mvnw -o install -DskipTests -pl slim-job-runner-core,slim-job-runner-storage-tck`

## Static checks that fail the build
- Checkstyle: max 7 parameters per method/constructor. Group related arguments
  (e.g. pass `JobScheduler.Options`) instead of adding an 8th.
- forbiddenapis: no default-locale APIs, so `MessageFormat.format(...)` and similar are rejected.
  Use `Locale.ROOT` if formatting is really needed.

## Logging (`System.Logger`)
- Placeholders are `MessageFormat` style `{0}`, not `%d`/`%s`.
- `log(Level, String, Object...)` does NOT treat a trailing Throwable as the exception; the stack
  trace is lost. When logging an exception use `log(Level, String, Throwable)` with string
  concatenation: `LOGGER.log(Level.ERROR, "failed to mark job " + id + " failed", e);`
- Never log job `params`; they may contain sensitive data. Log the job id and type.

## Behavior and design decisions
- Delivery is at-least-once (documented on `JobHandler`). `JobOptions.maxTimeout` is the claim
  length only. The handler is not interrupted, and a job running past it can be requeued and
  run twice. A heartbeat/lease redesign was tried and rejected as too complex.
- Storage failures while recording a job's outcome are logged, not rethrown. The job is
  recovered by the orphan cleanup.
- `BackoffPolicy.delayFor(n)` gets the 1-based retry number: `job.attempts() + 1`.
- `close()` waits up to `Options.shutdownTimeout` for running jobs. Running jobs are tracked
  through the `maxConcurrentJobs` semaphore because the `Executor` is owned by the caller.

## Tests
- Store behavior goes in `storage-tck` (`StorageProviderContractTest`, `JobSchedulerContractTest`)
  so every backend runs it, not in one store's test.
- `StorageInspector.ageClaim(id, age)` means "pretend the job was claimed `age` ago". Repeated
  calls behave differently per store (JDBC shifts the claim cumulatively, Mongo and in-memory set
  it from now), so don't rely on calls adding up.
- Timing-based tests: rerun a few times to check for flakiness before calling them done.

## Git
- Don't commit unless asked.
