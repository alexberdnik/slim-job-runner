package uk.co.berdnik.slimjobrunner.core.api;

import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.concurrent.Executor;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.internal.CoreJobScheduler;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

/**
 * Schedules jobs and runs them through a {@link JobHandler}.
 *
 * <p>Jobs are delivered at least once and may run more than once, see {@link JobHandler} for when.
 */
public interface JobScheduler extends AutoCloseable {
    void start();

    default String schedule(final JobDetails details) {
        return schedule(Duration.ZERO, details);
    }

    default String schedule(final Duration delay, final JobDetails details) {
        return schedule(delay, details, null);
    }

    String schedule(Duration delay, JobDetails details, @Nullable JobOptions options);

    @Override
    void close();

    static JobScheduler create(
            final StorageProvider storage,
            final JobHandler jobHandler,
            final Executor executor,
            final BackoffPolicy backoffPolicy,
            final JobOptions defaultJobOptions,
            final Options schedulerOptions) {
        return CoreJobScheduler.create(
                storage, jobHandler, executor, backoffPolicy, defaultJobOptions, schedulerOptions);
    }

    /**
     * Scheduler options.
     *
     * @param maxConcurrentJobs maximum number of jobs this scheduler runs at the same time.
     * @param pollInterval how long the dispatcher waits for due jobs before polling storage again.
     * @param shutdownTimeout how long {@link #close()} waits for running jobs to finish. Jobs still
     *     running after it keep their claim and are requeued once their lease expires.
     * @param cleanupInterval how often orphaned jobs are requeued. Checked by the dispatcher, so
     *     the actual interval can be up to {@code pollInterval} longer.
     */
    record Options(
            int maxConcurrentJobs,
            Duration pollInterval,
            Duration shutdownTimeout,
            Duration cleanupInterval) {
        public Options {
            if (maxConcurrentJobs < 1) {
                throw new IllegalArgumentException("maxConcurrentJobs < 1");
            }
            if (!requireNonNull(pollInterval, "pollInterval").isPositive()) {
                throw new IllegalArgumentException("pollInterval <= 0");
            }
            if (requireNonNull(shutdownTimeout, "shutdownTimeout").isNegative()) {
                throw new IllegalArgumentException("shutdownTimeout < 0");
            }
            if (!requireNonNull(cleanupInterval, "cleanupInterval").isPositive()) {
                throw new IllegalArgumentException("cleanupInterval <= 0");
            }
        }
    }
}
