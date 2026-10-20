package uk.co.berdnik.slimjobrunner.store.inmemory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobHandler;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.api.NonRetryableJobException;

final class JobSchedulerTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);
    private static final JobOptions JOB_OPTIONS = new JobOptions(3, Duration.ofSeconds(10));
    private static final BackoffPolicy NO_BACKOFF = attempt -> Duration.ZERO;
    private static final JobScheduler.Options SCHEDULER_OPTIONS =
            new JobScheduler.Options(
                    4, Duration.ofMillis(10), Duration.ofSeconds(10), Duration.ofHours(1));

    private final ConcurrentMap<String, InMemoryJob> jobs = new ConcurrentHashMap<>();
    private final InMemoryStorageProvider storage =
            new InMemoryStorageProvider("test-node", jobs, Clock.systemUTC());
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    @AfterEach
    void tearDown() {
        executor.close();
    }

    @Test
    void processesImmediatelyScheduledJob() throws InterruptedException {
        final var latch = new CountDownLatch(1);
        final var received = new AtomicReference<JobDetails>();
        try (var scheduler =
                startScheduler(
                        (type, params) -> {
                            received.set(new JobDetails(type, params));
                            latch.countDown();
                        },
                        SCHEDULER_OPTIONS)) {

            final var details =
                    new JobDetails("send-email", Map.of("recipient", "user@example.com"));
            final var id = scheduler.schedule(details);

            await(latch);
            assertEquals(details, received.get());
            awaitJobCompleted(id);
        }
    }

    @Test
    void processesDelayedJobOnlyAfterDelay() throws InterruptedException {
        final var latch = new CountDownLatch(1);
        try (var scheduler =
                startScheduler((type, params) -> latch.countDown(), SCHEDULER_OPTIONS)) {
            final var delay = Duration.ofMillis(300);
            final var scheduledAt = Instant.now();

            final var id = scheduler.schedule(delay, new JobDetails("delayed-job", Map.of()));

            await(latch);
            assertTrue(
                    Duration.between(scheduledAt, Instant.now()).compareTo(delay) >= 0,
                    "job ran before its delay had elapsed");
            awaitJobCompleted(id);
        }
    }

    @Test
    void retriesTransientFailureUntilItSucceeds() throws InterruptedException {
        final var attempts = new AtomicInteger();
        final var latch = new CountDownLatch(2);
        try (var scheduler =
                startScheduler(
                        (type, params) -> {
                            latch.countDown();
                            if (attempts.incrementAndGet() == 1) {
                                throw new IllegalStateException("transient failure");
                            }
                        },
                        SCHEDULER_OPTIONS)) {

            final var id =
                    scheduler.schedule(
                            Duration.ZERO,
                            new JobDetails("flaky-job", Map.of()),
                            new JobOptions(3, Duration.ofSeconds(10)));

            await(latch);
            awaitJobCompleted(id);
            assertEquals(2, attempts.get());
        }
    }

    @Test
    void doesNotRetryNonRetryableFailure() throws InterruptedException {
        final var attempts = new AtomicInteger();
        try (var scheduler =
                startScheduler(
                        (type, params) -> {
                            attempts.incrementAndGet();
                            throw new NonRetryableJobException("permanent failure");
                        },
                        SCHEDULER_OPTIONS)) {

            final var id =
                    scheduler.schedule(
                            Duration.ZERO,
                            new JobDetails("doomed-job", Map.of()),
                            new JobOptions(5, Duration.ofSeconds(10)));

            awaitJobCompleted(id);
            assertEquals(1, attempts.get());
        }
    }

    @Test
    void stopsRetryingAfterMaxRetriesAreExhausted() throws InterruptedException {
        final var attempts = new AtomicInteger();
        final var latch = new CountDownLatch(3);
        try (var scheduler =
                startScheduler(
                        (type, params) -> {
                            latch.countDown();
                            attempts.incrementAndGet();
                            throw new IllegalStateException("always failing");
                        },
                        SCHEDULER_OPTIONS)) {

            final var id =
                    scheduler.schedule(
                            Duration.ZERO,
                            new JobDetails("always-failing-job", Map.of()),
                            new JobOptions(2, Duration.ofSeconds(10)));

            await(latch);
            awaitJobCompleted(id);
            assertEquals(3, attempts.get());
        }
    }

    @Test
    void processesAllScheduledJobs() throws InterruptedException {
        final var jobCount = 5;
        final var latch = new CountDownLatch(jobCount);
        try (var scheduler =
                startScheduler((type, params) -> latch.countDown(), SCHEDULER_OPTIONS)) {

            for (int i = 0; i < jobCount; i++) {
                scheduler.schedule(new JobDetails("job-" + i, Map.of("index", i)));
            }

            await(latch);
            assertEquals(0, latch.getCount());
        }
    }

    @Test
    void limitsNumberOfConcurrentlyProcessedJobs() throws InterruptedException {
        final var maxConcurrentJobs = 2;
        final var jobCount = 6;
        final var active = new AtomicInteger();
        final var maxActive = new AtomicInteger();
        final var completed = new CountDownLatch(jobCount);
        try (var scheduler =
                startScheduler(
                        (type, params) -> {
                            maxActive.accumulateAndGet(active.incrementAndGet(), Math::max);
                            try {
                                Thread.sleep(50);
                            } catch (final InterruptedException e) {
                                Thread.currentThread().interrupt();
                            } finally {
                                active.decrementAndGet();
                            }
                            completed.countDown();
                        },
                        new JobScheduler.Options(
                                maxConcurrentJobs,
                                Duration.ofMillis(10),
                                Duration.ofSeconds(10),
                                Duration.ofHours(1)))) {

            for (int i = 0; i < jobCount; i++) {
                scheduler.schedule(new JobDetails("concurrent-job-" + i, Map.of()));
            }

            assertTrue(
                    completed.await(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS),
                    "not all jobs completed");
            assertTrue(
                    maxActive.get() <= maxConcurrentJobs,
                    () -> "observed " + maxActive.get() + " concurrently running jobs");
        }
    }

    private JobScheduler startScheduler(
            final JobHandler handler, final JobScheduler.Options schedulerOptions) {
        final var created =
                JobScheduler.create(
                        storage, handler, executor, NO_BACKOFF, JOB_OPTIONS, schedulerOptions);
        created.start();
        return created;
    }

    private static void await(final CountDownLatch latch) throws InterruptedException {
        assertTrue(
                latch.await(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS),
                "jobs did not complete within " + AWAIT_TIMEOUT);
    }

    private void awaitJobCompleted(final String id) throws InterruptedException {
        final var deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        while (!isCompleted(id) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(isCompleted(id), () -> "job did not complete: " + id);
    }

    private boolean isCompleted(final String id) {
        final var job = jobs.get(id);
        return job != null && job.state().isTerminal();
    }
}
