package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class DispatchLoopTask implements Runnable {
    private static final Logger LOGGER = System.getLogger(DispatchLoopTask.class.getName());

    private final Executor executor;
    private final StorageProvider storage;
    private final JobProcessor jobProcessor;
    private final Signal wakeUp;
    private final Semaphore availableSlots;
    private final long pollIntervalMs;
    private final long cleanupIntervalNanos;

    public DispatchLoopTask(
            final Executor executor,
            final StorageProvider storage,
            final JobProcessor jobProcessor,
            final Signal wakeUp,
            final Semaphore availableSlots,
            final long pollIntervalMs,
            final long cleanupIntervalMs) {
        this.executor = executor;
        this.storage = storage;
        this.jobProcessor = jobProcessor;
        this.wakeUp = wakeUp;
        this.availableSlots = availableSlots;
        this.pollIntervalMs = pollIntervalMs;
        this.cleanupIntervalNanos = TimeUnit.MILLISECONDS.toNanos(cleanupIntervalMs);
    }

    @Override
    public void run() {
        LOGGER.log(Level.INFO, "dispatch thread started");
        long nextCleanup = System.nanoTime();
        while (!Thread.currentThread().isInterrupted()) {
            if (System.nanoTime() - nextCleanup >= 0) {
                cleanOrphanedJobs();
                nextCleanup = System.nanoTime() + cleanupIntervalNanos;
            }
            final int submitted = dispatch();
            if (submitted == 0) {
                wakeUp.join(pollIntervalMs);
            }
        }
        LOGGER.log(Level.INFO, "dispatch thread stopped");
    }

    void cleanOrphanedJobs() {
        try {
            final int requeued = storage.requeueOrphanedJobs();
            if (requeued > 0) {
                LOGGER.log(Level.DEBUG, "cleanOrphanedJobs: {0} requeued", requeued);
            }
        } catch (final RuntimeException e) {
            LOGGER.log(Level.ERROR, "cleanOrphanedJobs: storage failure", e);
        }
    }

    int dispatch() {
        final var slots = availableSlots.drainPermits();
        LOGGER.log(Level.DEBUG, "dispatch: {0} slots available", slots);
        final var jobs = fetchDueAndClaim(slots);
        int submitted = 0;
        try {
            for (final var job : jobs) {
                try {
                    executor.execute(() -> {
                        try {
                            jobProcessor.processJob(job);
                        } finally {
                            availableSlots.release();
                            wakeUp.send();
                        }
                    });
                    submitted++;
                } catch (final RejectedExecutionException e) {
                    LOGGER.log(Level.WARNING, "dispatch: job rejected {0}", job.id());
                    release(job);
                }
            }
        } finally {
            availableSlots.release(slots - submitted);
        }
        LOGGER.log(Level.DEBUG, "dispatch: {0} submitted", submitted);
        return submitted;
    }

    private void release(final Job job) {
        try {
            storage.release(job.id());
        } catch (final RuntimeException e) {
            LOGGER.log(Level.ERROR, "release: storage failure", e);
        }
    }

    private List<Job> fetchDueAndClaim(final int maxJobsToSchedule) {
        if (maxJobsToSchedule == 0) {
            return List.of();
        }
        try {
            return storage.fetchDueAndClaim(maxJobsToSchedule);
        } catch (final RuntimeException e) {
            LOGGER.log(Level.ERROR, "fetchDueAndClaim: storage failure", e);
            return List.of();
        }
    }
}
