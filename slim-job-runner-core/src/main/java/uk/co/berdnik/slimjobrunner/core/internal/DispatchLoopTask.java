package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class DispatchLoopTask implements Runnable {
    private static final Logger logger = System.getLogger(DispatchLoopTask.class.getName());

    private final Executor executor;
    private final StorageProvider storage;
    private final JobProcessor jobProcessor;
    private final Signal jobAdded;
    private final Semaphore availableSlots;
    private final Duration processingTimeout;
    private final long pollIntervalMs;

    public DispatchLoopTask(
            final Executor executor,
            final StorageProvider storage,
            final JobProcessor jobProcessor,
            final Signal jobAdded,
            final JobScheduler.Options schedulerOptions) {
        this(
                executor,
                storage,
                jobProcessor,
                jobAdded,
                new Semaphore(schedulerOptions.maxConcurrentJobs()),
                schedulerOptions.processingTimeout(),
                schedulerOptions.pollInterval().toMillis());
    }

    public DispatchLoopTask(
            final Executor executor,
            final StorageProvider storage,
            final JobProcessor jobProcessor,
            final Signal jobAdded,
            final Semaphore availableSlots,
            final Duration processingTimeout,
            final long pollIntervalMs) {
        this.executor = executor;
        this.storage = storage;
        this.jobProcessor = jobProcessor;
        this.jobAdded = jobAdded;
        this.availableSlots = availableSlots;
        this.processingTimeout = processingTimeout;
        this.pollIntervalMs = pollIntervalMs;
    }

    @Override
    public void run() {
        logger.log(Level.INFO, "dispatch thread started");
        while (!Thread.currentThread().isInterrupted()) {
            final int submitted = dispatch();
            if (submitted == 0) {
                jobAdded.join(pollIntervalMs);
            }
        }
        logger.log(Level.INFO, "dispatch thread stopped");
    }

    int dispatch() {
        final var slots = availableSlots.drainPermits();
        logger.log(Level.DEBUG, "dispatch: {0} slots available", slots);
        final var jobs = fetchDueAndClaim(slots);
        int submitted = 0;
        try {
            for (final var job : jobs) {
                try {
                    executor.execute(
                            () -> {
                                try {
                                    jobProcessor.processJob(job);
                                } finally {
                                    availableSlots.release();
                                }
                            });
                    submitted++;
                } catch (final RejectedExecutionException e) {
                    logger.log(Level.WARNING, "dispatch: job rejected {0}", job.id());
                    release(job);
                }
            }
        } finally {
            availableSlots.release(slots - submitted);
        }
        logger.log(Level.DEBUG, "dispatch: {0} submitted", submitted);
        return submitted;
    }

    private void release(final Job job) {
        try {
            storage.release(job.id());
        } catch (final RuntimeException e) {
            logger.log(Level.ERROR, "release: storage failure", e);
        }
    }

    private List<Job> fetchDueAndClaim(final int maxJobsToSchedule) {
        if (maxJobsToSchedule == 0) {
            return List.of();
        }
        try {
            return storage.fetchDueAndClaim(maxJobsToSchedule, processingTimeout);
        } catch (final RuntimeException e) {
            logger.log(Level.ERROR, "fetchDueAndClaim: storage failure", e);
            return List.of();
        }
    }
}
