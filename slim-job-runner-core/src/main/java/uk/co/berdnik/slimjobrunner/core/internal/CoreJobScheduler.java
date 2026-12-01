package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobHandler;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class CoreJobScheduler implements JobScheduler {
    private static final Logger LOGGER = System.getLogger(CoreJobScheduler.class.getName());

    private final StorageProvider storage;
    private final JobOptions defaultJobOptions;
    private final Signal jobAdded;
    private final Thread dispatchWorker;
    private final Thread cleanupWorker;
    private final Semaphore availableSlots;
    private final int maxConcurrentJobs;
    private final Duration shutdownTimeout;

    public CoreJobScheduler(
            final StorageProvider storage,
            final JobHandler jobHandler,
            final Executor executor,
            final BackoffPolicy backoffPolicy,
            final JobOptions defaultJobOptions,
            final Options schedulerOptions) {
        final var signal = new Signal();
        final var slots = new Semaphore(schedulerOptions.maxConcurrentJobs());
        final var jobProcessor = new JobProcessor(storage, jobHandler, backoffPolicy);
        final var dispatcher =
                Thread.ofVirtual()
                        .name("dispatch-loop-task")
                        .unstarted(
                                new DispatchLoopTask(
                                        executor,
                                        storage,
                                        jobProcessor,
                                        signal,
                                        slots,
                                        schedulerOptions.pollInterval().toMillis()));
        final var cleaner =
                Thread.ofVirtual()
                        .name("clean-orphaned-jobs-task")
                        .unstarted(new CleanOrphanedJobsTask(storage, schedulerOptions));
        this.storage = storage;
        this.defaultJobOptions = defaultJobOptions;
        this.jobAdded = signal;
        this.dispatchWorker = dispatcher;
        this.cleanupWorker = cleaner;
        this.availableSlots = slots;
        this.maxConcurrentJobs = schedulerOptions.maxConcurrentJobs();
        this.shutdownTimeout = schedulerOptions.shutdownTimeout();
    }

    CoreJobScheduler(
            final StorageProvider storage,
            final JobOptions defaultJobOptions,
            final Signal jobAdded,
            final Thread dispatchWorker,
            final Thread cleanupWorker,
            final Semaphore availableSlots,
            final Options schedulerOptions) {
        this.storage = storage;
        this.defaultJobOptions = defaultJobOptions;
        this.jobAdded = jobAdded;
        this.dispatchWorker = dispatchWorker;
        this.cleanupWorker = cleanupWorker;
        this.availableSlots = availableSlots;
        this.maxConcurrentJobs = schedulerOptions.maxConcurrentJobs();
        this.shutdownTimeout = schedulerOptions.shutdownTimeout();
    }

    @Override
    public void start() {
        LOGGER.log(Level.DEBUG, "start");
        dispatchWorker.start();
        cleanupWorker.start();
    }

    @Override
    public String schedule(
            final Duration delay, final JobDetails details, final @Nullable JobOptions options) {
        final var jobOptions = options == null ? defaultJobOptions : options;
        final var jobId = storage.newJob(delay, details, jobOptions);
        LOGGER.log(
                Level.DEBUG,
                "schedule: job {0} of type {1} in {2}, {3}",
                jobId,
                details.type(),
                delay,
                jobOptions);
        jobAdded.send();
        return jobId;
    }

    /**
     * Stops claiming new jobs and waits up to {@link Options#shutdownTimeout()} for running jobs to
     * finish. Jobs still running after the timeout are not interrupted; they keep their claim and
     * are requeued once their lease expires.
     */
    @Override
    public void close() {
        LOGGER.log(Level.DEBUG, "close");
        final long deadline = System.nanoTime() + shutdownTimeout.toNanos();
        dispatchWorker.interrupt();
        cleanupWorker.interrupt();
        try {
            dispatchWorker.join(remaining(deadline));
            cleanupWorker.join(remaining(deadline));
            awaitRunningJobs(deadline);
        } catch (final InterruptedException e) {
            LOGGER.log(Level.WARNING, "close", e);
            Thread.currentThread().interrupt();
        }
    }

    private void awaitRunningJobs(final long deadline) throws InterruptedException {
        // every running job holds a slot, so all slots being free means no job is running
        if (availableSlots.tryAcquire(
                maxConcurrentJobs, remaining(deadline).toNanos(), TimeUnit.NANOSECONDS)) {
            availableSlots.release(maxConcurrentJobs);
        } else {
            LOGGER.log(
                    Level.WARNING,
                    "close: {0} job(s) still running after {1}, they will be requeued once their"
                            + " lease expires",
                    maxConcurrentJobs - availableSlots.availablePermits(),
                    shutdownTimeout);
        }
    }

    private static Duration remaining(final long deadline) {
        return Duration.ofNanos(Math.max(0, deadline - System.nanoTime()));
    }
}
