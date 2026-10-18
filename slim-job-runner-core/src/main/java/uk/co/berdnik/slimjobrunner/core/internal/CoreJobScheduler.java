package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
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
    private final Worker dispatchWorker;
    private final Worker cleanupWorker;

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
                new ThreadWorker(
                        new DispatchLoopTask(
                                executor, storage, jobProcessor, signal, schedulerOptions),
                        true);
        final var cleaner =
                new ThreadWorker(new CleanOrphanedJobsTask(storage, schedulerOptions), true);
        this.storage = storage;
        this.defaultJobOptions = defaultJobOptions;
        this.jobAdded = signal;
        this.dispatchWorker = dispatcher;
        this.cleanupWorker = cleaner;
    }

    public CoreJobScheduler(
            final StorageProvider storage,
            final JobOptions defaultJobOptions,
            final Signal jobAdded,
            final Worker dispatchWorker,
            final Worker cleanupWorker) {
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
        LOGGER.log(Level.DEBUG, "schedule: %d %d %d", delay, details, options);
        final var jobOptions = options == null ? defaultJobOptions : options;
        final var jobId = storage.newJob(delay, details, jobOptions);
        jobAdded.send();
        return jobId;
    }

    @Override
    public void close() {
        LOGGER.log(Level.DEBUG, "close");
        dispatchWorker.stop(defaultJobOptions.maxTimeout().toMillis());
        cleanupWorker.stop(defaultJobOptions.maxTimeout().toMillis());
    }

    public interface Worker {
        void start();

        void stop(long timeoutMs);
    }

    public static final class ThreadWorker implements Worker {
        private final Thread thread;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        public ThreadWorker(final Runnable task, final boolean virtual) {
            this.thread =
                    virtual
                            ? Thread.ofVirtual().unstarted(task)
                            : Thread.ofPlatform().unstarted(task);
        }

        @Override
        public void start() {
            thread.start();
        }

        @Override
        public void stop(final long timeoutMs) {
            if (!closed.compareAndSet(false, true)) {
                thread.interrupt();
                try {
                    thread.join(timeoutMs);
                } catch (final InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
