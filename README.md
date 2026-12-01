# slim-job-runner

A small async job runner for Java 21+, for small projects and workloads. Jobs are stored in your
existing database, retried with backoff, and safe to run from several nodes at once.

- `core` has no runtime dependencies (only jspecify annotations).
- Pluggable storage: in-memory, JDBC (PostgreSQL, SQLite) and MongoDB.
- Runs jobs on an `Executor` you provide, e.g. virtual threads.

## Modules

| Artifact                   | Purpose                                      |
|----------------------------|----------------------------------------------|
| `slim-job-runner-core`     | Scheduler API and implementation             |
| `slim-job-runner-inmemory` | In-memory storage, for tests and single runs |
| `slim-job-runner-jdbc`     | PostgreSQL and SQLite storage                |
| `slim-job-runner-mongo`    | MongoDB storage                              |

Group id: `uk.co.berdnik`.

## Usage

```java
var storage = new JdbcStorageProvider("node-1", dataSource, new PostgresDialect("jobs"));
storage.init(); // creates the table and indexes if they don't exist

JobHandler handler = (type, params) -> {
    switch (type) {
        case "send-email" -> emails.send((String) params.get("to"));
        default -> throw new NonRetryableJobException("unknown job type: " + type);
    }
};

try (var executor = Executors.newVirtualThreadPerTaskExecutor();
        var scheduler = JobScheduler.create(
                storage,
                handler,
                executor,
                BackoffPolicy.DEFAULT,
                JobOptions.DEFAULT,
                new JobScheduler.Options(
                        10,                       // maxConcurrentJobs
                        Duration.ofSeconds(1),    // pollInterval
                        Duration.ofSeconds(30),   // shutdownTimeout
                        Duration.ofSeconds(30))))  // cleanupInterval
{
    scheduler.start();
    scheduler.schedule(new JobDetails("send-email", Map.of("to", "user@example.com")));
    scheduler.schedule(Duration.ofMinutes(5), new JobDetails("send-email", Map.of("to", "other@example.com")));
    // ...
}
```

Other storage providers:

```java
new SqliteDialect("jobs")                         // with JdbcStorageProvider
new MongoStorageProvider("node-1", collection)    // MongoCollection<Document>
new InMemoryStorageProvider()
```

Each node needs a unique node id.

## Behavior

- **At-least-once delivery.** A job can run more than once, so handlers should be idempotent.
  See the `JobHandler` javadoc for when this happens.
- **Retries.** A handler that throws is retried up to `JobOptions.maxRetries` times, with delays
  from the `BackoffPolicy`. Throw `NonRetryableJobException` to fail a job without retrying.
- **Timeouts.** `JobOptions.maxTimeout` is how long a node holds its claim on a running job. The
  handler is not interrupted. After the timeout the job is requeued, even if it is still running,
  so set it well above the longest expected run time.
- **Shutdown.** `close()` stops claiming new jobs and waits up to `shutdownTimeout` for running
  jobs to finish.
- **Params.** Job params are a `Map<String, Object>` of JSON-like values: strings, numbers,
  booleans, null, lists and maps. Numbers keep their value but not necessarily their boxed type.

## Building

```sh
./mvnw verify
```

Tests use embedded PostgreSQL and MongoDB, no external services needed. New storage providers
can be checked against the contract tests in `slim-job-runner-storage-tck`.
