package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.Objects;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobHandler;
import uk.co.berdnik.slimjobrunner.core.api.NonRetryableJobException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class JobProcessor {
    private static final Logger LOGGER = System.getLogger(JobProcessor.class.getName());

    private final StorageProvider storage;
    private final JobHandler jobHandler;
    private final BackoffPolicy backoffPolicy;

    public JobProcessor(
            final StorageProvider storage,
            final JobHandler jobHandler,
            final BackoffPolicy backoffPolicy) {
        this.storage = storage;
        this.jobHandler = jobHandler;
        this.backoffPolicy = backoffPolicy;
    }

    public void processJob(final Job job) {
        try {
            jobHandler.handle(job.details().type(), job.details().params());
        } catch (final NonRetryableJobException e) {
            LOGGER.log(Level.INFO, "processJob: job will not be retried", e);
            markFailed(job, Objects.toString(e.getMessage(), "job failed"));
            return;
        } catch (final RuntimeException e) {
            if (job.attempts() < job.options().maxRetries()) {
                LOGGER.log(Level.INFO, "processJob: job will be retried", e);
                final var delay = backoffPolicy.delayFor(job.attempts() + 1);
                markRescheduled(
                        job,
                        Objects.toString(e.getMessage(), "job failed (will be retried)"),
                        delay);
            } else {
                LOGGER.log(Level.INFO, "processJob: job retries exhausted", e);
                markFailed(
                        job,
                        Objects.toString(
                                e.getMessage(),
                                "job failed after " + job.attempts() + " attempts"));
            }
            return;
        }
        try {
            storage.markSucceeded(job.id());
        } catch (final RuntimeException e) {
            LOGGER.log(Level.ERROR, "processJob: failed to mark job " + job.id() + " succeeded", e);
        }
    }

    private void markFailed(final Job job, final String error) {
        try {
            storage.markFailed(job.id(), error);
        } catch (final RuntimeException e) {
            LOGGER.log(Level.ERROR, "processJob: failed to mark job " + job.id() + " failed", e);
        }
    }

    private void markRescheduled(final Job job, final String error, final Duration delay) {
        try {
            storage.markRescheduled(job.id(), error, delay);
        } catch (final RuntimeException e) {
            LOGGER.log(
                    Level.ERROR, "processJob: failed to mark job " + job.id() + " rescheduled", e);
        }
    }
}
