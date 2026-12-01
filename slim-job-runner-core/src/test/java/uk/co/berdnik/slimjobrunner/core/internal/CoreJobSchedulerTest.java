package uk.co.berdnik.slimjobrunner.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Semaphore;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

final class CoreJobSchedulerTest {

    private final StorageProvider storage = mock();
    private final Signal jobAdded = mock();
    private final Thread dispatchWorker = mock();
    private final Thread cleanupWorker = mock();

    private static final int MAX_CONCURRENT_JOBS = 2;

    private final Semaphore slots = new Semaphore(MAX_CONCURRENT_JOBS);
    private final JobOptions defaultOptions = createDefaultJobOptions();
    private final CoreJobScheduler scheduler = scheduler(Duration.ofSeconds(5));

    @Test
    void schedulePersistsJobAndSignalsDispatcher() {
        final var details = jobDetails();
        final var delay = Duration.ofSeconds(5);

        when(storage.newJob(delay, details, defaultOptions)).thenReturn("job-123");

        final var id = scheduler.schedule(delay, details);

        assertEquals("job-123", id);

        verify(storage).newJob(delay, details, defaultOptions);
        verify(jobAdded).send();
    }

    @Test
    void scheduleUsesProvidedOptions() {
        final var details = jobDetails();
        final var customOptions = createCustomJobOptions();
        final var delay = Duration.ZERO;

        when(storage.newJob(delay, details, customOptions)).thenReturn("job-456");

        scheduler.schedule(delay, details, customOptions);

        verify(storage).newJob(delay, details, customOptions);
        verify(jobAdded).send();
    }

    @Test
    void scheduleDoesNotSignalWhenStorageFails() {
        final var details = jobDetails();

        when(storage.newJob(any(Duration.class), eq(details), eq(defaultOptions)))
                .thenThrow(new IllegalStateException("storage failed"));

        assertThrows(
                IllegalStateException.class,
                () -> scheduler.schedule(Duration.ZERO, details, null));

        verifyNoInteractions(jobAdded);
    }

    @Test
    void startStartsBothWorkers() {
        scheduler.start();

        verify(dispatchWorker).start();
        verify(cleanupWorker).start();
    }

    @Test
    void closeClosesBothWorkers() {
        scheduler.close();

        verify(dispatchWorker).interrupt();
        verify(cleanupWorker).interrupt();
    }

    @Test
    void closeRestoresInterruptWhenJoinIsInterrupted() throws InterruptedException {
        doThrow(new InterruptedException("join interrupted"))
                .when(dispatchWorker)
                .join(any(Duration.class));

        Thread.currentThread().interrupt();
        try {
            scheduler.close();
            assertTrue(Thread.interrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void closeWaitsForRunningJobsToFinish() throws InterruptedException {
        slots.acquire();
        final var closer = Thread.ofVirtual().start(scheduler::close);

        assertFalse(closer.join(Duration.ofMillis(100)), "close returned while a job was running");

        slots.release();

        assertTrue(
                closer.join(Duration.ofSeconds(1)), "close did not return after the job finished");
        assertEquals(MAX_CONCURRENT_JOBS, slots.availablePermits());
    }

    @Test
    void closeGivesUpWaitingAfterShutdownTimeout() {
        final var impatient = scheduler(Duration.ofMillis(50));
        slots.acquireUninterruptibly();

        final var started = System.nanoTime();
        impatient.close();
        final var elapsed = Duration.ofNanos(System.nanoTime() - started);

        assertTrue(elapsed.compareTo(Duration.ofSeconds(1)) < 0, () -> "close took " + elapsed);
        assertEquals(MAX_CONCURRENT_JOBS - 1, slots.availablePermits());
    }

    @Test
    void closeCanBeCalledTwice() {
        scheduler.close();
        scheduler.close();

        assertEquals(MAX_CONCURRENT_JOBS, slots.availablePermits());
    }

    private CoreJobScheduler scheduler(final Duration shutdownTimeout) {
        return new CoreJobScheduler(
                storage,
                defaultOptions,
                jobAdded,
                dispatchWorker,
                cleanupWorker,
                slots,
                new JobScheduler.Options(
                        MAX_CONCURRENT_JOBS,
                        Duration.ofSeconds(1),
                        shutdownTimeout,
                        Duration.ofSeconds(1)));
    }

    private JobOptions createDefaultJobOptions() {
        return new JobOptions(10, Duration.ofMinutes(1));
    }

    private JobOptions createCustomJobOptions() {
        return new JobOptions(1, Duration.ofSeconds(1));
    }

    private JobDetails jobDetails() {
        return new JobDetails("test-job", Map.of());
    }
}
