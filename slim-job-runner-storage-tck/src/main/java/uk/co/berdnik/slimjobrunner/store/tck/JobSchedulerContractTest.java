package uk.co.berdnik.slimjobrunner.store.tck;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobHandler;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.api.NonRetryableJobException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

/**
 * Contract every {@link StorageProvider} must satisfy when it drives a real {@link JobScheduler}.
 *
 * <p>Subclasses supply the provider under test through {@link #createProvider(String)}, a way to
 * empty its storage through {@link #clearStorage()} and a way to observe job completion through
 * {@link #isFinished(String)}. The suite starts a real scheduler over a fresh provider for every
 * test and closes both afterwards.
 *
 * <p>The contract, in short:
 *
 * <ul>
 *   <li>the handler receives the scheduled job details;
 *   <li>a delayed job runs only after its delay has elapsed;
 *   <li>a transient failure is retried until the job succeeds;
 *   <li>a non-retryable failure and an exhausted retry budget both stop further attempts;
 *   <li>every scheduled job runs, with at most {@code maxConcurrentJobs} running at a time.
 * </ul>
 */
@SuppressWarnings("resource")
public abstract class JobSchedulerContractTest {

    /** Node id of the scheduler under test. */
    protected static final String NODE_ID = "test-node";

    /** Maximum time a test waits for the scheduler to make progress. */
    protected static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);

    /**
     * Slack for comparing the delay of a job with the time it actually ran: stored timestamps are
     * truncated to milliseconds and the scheduler compares them with its own clock.
     */
    private static final Duration DELAY_TOLERANCE = Duration.ofMillis(50);

    private static final JobOptions DEFAULT_JOB_OPTIONS = new JobOptions(3, Duration.ofSeconds(10));

    private static final BackoffPolicy NO_BACKOFF = attempt -> Duration.ZERO;

    private static final JobScheduler.Options SCHEDULER_OPTIONS =
            new JobScheduler.Options(
                    4, Duration.ofMillis(10), Duration.ofSeconds(10), Duration.ofHours(1));

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    private @Nullable StorageProvider storage;
    private @Nullable JobScheduler scheduler;

    /**
     * Creates the storage provider under test.
     *
     * @param nodeId node id the scheduler claims jobs for.
     * @return a provider backed by the storage {@link #clearStorage()} empties.
     */
    protected abstract StorageProvider createProvider(String nodeId);

    /** Removes all stored jobs; called before every test. */
    protected abstract void clearStorage();

    /** {@code true} once the job is finished and will never run again. */
    protected abstract boolean isFinished(String id);

    @BeforeEach
    void setUpStorage() {
        clearStorage();
        storage = createProvider(NODE_ID);
    }

    @AfterEach
    void tearDownScheduler() {
        if (scheduler != null) {
            scheduler.close();
        }
        executor.close();
    }

    @Test
    void processesImmediatelyScheduledJob() throws InterruptedException {
        final var handled = new CountDownLatch(1);
        final var received = new AtomicReference<@Nullable JobDetails>();
        final var scheduler =
                startScheduler(
                        (type, params) -> {
                            received.set(new JobDetails(type, params));
                            handled.countDown();
                        },
                        SCHEDULER_OPTIONS);

        final var details = new JobDetails("send-email", Map.of("recipient", "user@example.com"));
        final var id = scheduler.schedule(details);

        await(handled);
        awaitFinished(id);

        assertEquals(details, received.get());
    }

    @Test
    void processesDelayedJobOnlyAfterDelay() throws InterruptedException {
        final var ranAt = new AtomicReference<@Nullable Instant>();
        final var scheduler =
                startScheduler((type, params) -> ranAt.set(Instant.now()), SCHEDULER_OPTIONS);
        final var delay = Duration.ofMillis(300);
        final var scheduledAt = Instant.now();

        final var id = scheduler.schedule(delay, new JobDetails("delayed-job", Map.of()));

        awaitFinished(id);

        final var elapsed = Duration.between(scheduledAt, requireNonNull(ranAt.get()));
        assertTrue(
                elapsed.compareTo(delay.minus(DELAY_TOLERANCE)) >= 0,
                () -> "the job ran after " + elapsed + ", before its delay of " + delay);
    }

    @Test
    void retriesTransientFailureUntilItSucceeds() throws InterruptedException {
        final var attempts = new AtomicInteger();
        final var handled = new CountDownLatch(2);
        final var scheduler =
                startScheduler(
                        (type, params) -> {
                            handled.countDown();
                            if (attempts.incrementAndGet() == 1) {
                                throw new IllegalStateException("transient failure");
                            }
                        },
                        SCHEDULER_OPTIONS);

        final var id =
                scheduler.schedule(
                        Duration.ZERO,
                        new JobDetails("flaky-job", Map.of()),
                        new JobOptions(3, Duration.ofSeconds(10)));

        await(handled);
        awaitFinished(id);

        assertEquals(2, attempts.get());
    }

    @Test
    void doesNotRetryNonRetryableFailure() throws InterruptedException {
        final var attempts = new AtomicInteger();
        final var scheduler =
                startScheduler(
                        (type, params) -> {
                            attempts.incrementAndGet();
                            throw new NonRetryableJobException("permanent failure");
                        },
                        SCHEDULER_OPTIONS);

        final var id =
                scheduler.schedule(
                        Duration.ZERO,
                        new JobDetails("doomed-job", Map.of()),
                        new JobOptions(5, Duration.ofSeconds(10)));

        awaitFinished(id);

        assertEquals(1, attempts.get());
    }

    @Test
    void stopsRetryingAfterMaxRetriesAreExhausted() throws InterruptedException {
        final var attempts = new AtomicInteger();
        final var handled = new CountDownLatch(3);
        final var scheduler =
                startScheduler(
                        (type, params) -> {
                            handled.countDown();
                            attempts.incrementAndGet();
                            throw new IllegalStateException("always failing");
                        },
                        SCHEDULER_OPTIONS);

        final var id =
                scheduler.schedule(
                        Duration.ZERO,
                        new JobDetails("always-failing-job", Map.of()),
                        new JobOptions(2, Duration.ofSeconds(10)));

        await(handled);
        awaitFinished(id);

        assertEquals(3, attempts.get());
    }

    @Test
    void processesAllScheduledJobs() throws InterruptedException {
        final var jobCount = 5;
        final var handled = new CountDownLatch(jobCount);
        final var scheduler =
                startScheduler((type, params) -> handled.countDown(), SCHEDULER_OPTIONS);
        final var ids = new ArrayList<String>();

        for (int i = 0; i < jobCount; i++) {
            ids.add(scheduler.schedule(new JobDetails("job-" + i, Map.of("index", i))));
        }

        await(handled);
        for (final var id : ids) {
            awaitFinished(id);
        }
    }

    @Test
    void limitsNumberOfConcurrentlyProcessedJobs() throws InterruptedException {
        final var maxConcurrentJobs = 2;
        final var jobCount = 6;
        final var active = new AtomicInteger();
        final var maxActive = new AtomicInteger();
        final var scheduler =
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
                        },
                        new JobScheduler.Options(
                                maxConcurrentJobs,
                                SCHEDULER_OPTIONS.pollInterval(),
                                SCHEDULER_OPTIONS.processingTimeout(),
                                SCHEDULER_OPTIONS.cleanupInterval()));
        final var ids = new ArrayList<String>();

        for (int i = 0; i < jobCount; i++) {
            ids.add(scheduler.schedule(new JobDetails("concurrent-job-" + i, Map.of())));
        }

        for (final var id : ids) {
            awaitFinished(id);
        }

        assertTrue(
                maxActive.get() <= maxConcurrentJobs,
                () -> "observed " + maxActive.get() + " concurrently running jobs");
        assertEquals(0, active.get());
    }

    /** Starts a scheduler over the storage of this test; closed after the test. */
    protected final JobScheduler startScheduler(
            final JobHandler handler, final JobScheduler.Options options) {
        final var created =
                JobScheduler.create(
                        storage(), handler, executor, NO_BACKOFF, DEFAULT_JOB_OPTIONS, options);
        created.start();
        scheduler = created;
        return created;
    }

    /** Provider under test, created for every test. */
    protected final StorageProvider storage() {
        return requireNonNull(storage);
    }

    /** Waits until the job is {@link #isFinished(String) finished}. */
    protected final void awaitFinished(final String id) throws InterruptedException {
        final var deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (isFinished(id)) {
                return;
            }
            Thread.sleep(10);
        }
        assertTrue(
                isFinished(id), () -> "the job did not finish within " + AWAIT_TIMEOUT + ": " + id);
    }

    private static void await(final CountDownLatch latch) throws InterruptedException {
        assertTrue(
                latch.await(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS),
                () -> "the jobs did not run within " + AWAIT_TIMEOUT);
    }
}
