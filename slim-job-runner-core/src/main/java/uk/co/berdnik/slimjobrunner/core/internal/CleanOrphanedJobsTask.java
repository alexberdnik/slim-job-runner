package uk.co.berdnik.slimjobrunner.core.internal;

import static java.util.Objects.requireNonNull;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class CleanOrphanedJobsTask implements Runnable {
    private static final Logger logger = System.getLogger(CleanOrphanedJobsTask.class.getName());
    private final StorageProvider storage;
    private final Duration cleanupInterval;
    private final Duration orphanedTimeout;

    CleanOrphanedJobsTask(
            final StorageProvider storage, final JobScheduler.Options schedulerOptions) {
        this.storage = requireNonNull(storage, "storage");
        requireNonNull(schedulerOptions, "schedulerOptions");
        this.cleanupInterval = schedulerOptions.cleanupInterval();
        this.orphanedTimeout = schedulerOptions.processingTimeout().multipliedBy(2);
    }

    @Override
    public void run() {
        logger.log(Level.INFO, "clean thread started");
        while (!Thread.currentThread().isInterrupted()) {
            try {
                cleanOrphanedJobs();
                Thread.sleep(cleanupInterval);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (final RuntimeException e) {
                logger.log(Level.WARNING, "clean failed", e);
            }
        }
        logger.log(Level.INFO, "clean thread stopped");
    }

    void cleanOrphanedJobs() {
        final int requeued = storage.requeueOrphanedJobs(orphanedTimeout);
        if (requeued > 0) {
            logger.log(Level.DEBUG, "cleanOrphanedJobs: {0} requeued", requeued);
        }
    }
}
