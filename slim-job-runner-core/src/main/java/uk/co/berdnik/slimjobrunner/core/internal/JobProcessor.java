package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Objects;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobHandler;
import uk.co.berdnik.slimjobrunner.core.api.NonRetryableJobException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

final class JobProcessor {
    private static final Logger LOGGER = System.getLogger(JobProcessor.class.getName());

    private final StorageProvider storage;
    private final JobHandler jobHandler;
    private final BackoffPolicy backoffPolicy;

    JobProcessor(
            final StorageProvider storage,
            final JobHandler jobHandler,
            final BackoffPolicy backoffPolicy) {
        this.storage = storage;
        this.jobHandler = jobHandler;
        this.backoffPolicy = backoffPolicy;
    }

    void processJob(final Job job) {
        try {
            jobHandler.handle(job.details().type(), job.details().params());
        } catch (final NonRetryableJobException e) {
            LOGGER.log(Level.INFO, "processJob: job will not be retried", e);
            final var error = Objects.toString(e.getMessage(), "job failed");
            storeOutcome(job, "failed", () -> storage.markFailed(job.id(), error));
            return;
        } catch (final RuntimeException e) {
            if (job.attempts() < job.options().maxRetries()) {
                LOGGER.log(Level.INFO, "processJob: job will be retried", e);
                final var delay = backoffPolicy.delayFor(job.attempts() + 1);
                final var error = Objects.toString(e.getMessage(), "job failed (will be retried)");
                storeOutcome(
                        job, "rescheduled", () -> storage.markRescheduled(job.id(), error, delay));
            } else {
                LOGGER.log(Level.INFO, "processJob: job retries exhausted", e);
                final var error =
                        Objects.toString(
                                e.getMessage(), "job failed after " + job.attempts() + " attempts");
                storeOutcome(job, "failed", () -> storage.markFailed(job.id(), error));
            }
            return;
        }
        storeOutcome(job, "succeeded", () -> storage.markSucceeded(job.id()));
    }

    /** Stores the outcome; a failure is logged and the job is left to the orphan cleanup. */
    private static void storeOutcome(final Job job, final String outcome, final Runnable update) {
        try {
            update.run();
        } catch (final RuntimeException e) {
            LOGGER.log(
                    Level.ERROR, "processJob: failed to mark job " + job.id() + " " + outcome, e);
        }
    }
}
