package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.concurrent.Executor;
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

    public CoreJobScheduler(
            final StorageProvider storage,
            final JobHandler jobHandler,
            final Executor executor,
            final BackoffPolicy backoffPolicy,
            final JobOptions defaultJobOptions,
            final Options schedulerOptions) {
        final var signal = new Signal();
        final var jobProcessor = new JobProcessor(storage, jobHandler, backoffPolicy);
        final var dispatcher =
                Thread.ofVirtual()
                        .name("dispatch-loop-task")
                        .unstarted(
                                new DispatchLoopTask(
                                        executor, storage, jobProcessor, signal, schedulerOptions));
        final var cleaner =
                Thread.ofVirtual()
                        .name("clean-orphaned-jobs-task")
                        .unstarted(new CleanOrphanedJobsTask(storage, schedulerOptions));
        this.storage = storage;
        this.defaultJobOptions = defaultJobOptions;
        this.jobAdded = signal;
        this.dispatchWorker = dispatcher;
        this.cleanupWorker = cleaner;
    }

    CoreJobScheduler(
            final StorageProvider storage,
            final JobOptions defaultJobOptions,
            final Signal jobAdded,
            final Thread dispatchWorker,
            final Thread cleanupWorker) {
        this.storage = storage;
        this.defaultJobOptions = defaultJobOptions;
        this.jobAdded = jobAdded;
        this.dispatchWorker = dispatchWorker;
        this.cleanupWorker = cleanupWorker;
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

    @Override
    public void close() {
        LOGGER.log(Level.DEBUG, "close");
        dispatchWorker.interrupt();
        cleanupWorker.interrupt();
        try {
            dispatchWorker.join(defaultJobOptions.maxTimeout());
            cleanupWorker.join(defaultJobOptions.maxTimeout());
        } catch (final InterruptedException e) {
            LOGGER.log(Level.WARNING, "close", e);
            Thread.currentThread().interrupt();
        }
    }
}
