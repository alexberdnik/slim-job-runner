package uk.co.berdnik.slimjobrunner.core.internal;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Objects;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobHandler;
import uk.co.berdnik.slimjobrunner.core.api.NonRetryableJobException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class JobProcessor {
    private static final Logger logger = System.getLogger(JobProcessor.class.getName());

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
            try {
                storage.markSucceeded(job.id());
            } catch (final RuntimeException e) {
                logger.log(Level.ERROR, "processJob: storage error", e);
            }
        } catch (final NonRetryableJobException e) {
            logger.log(Level.INFO, "processJob: job will not be retried", e);
            storage.markFailed(job.id(), Objects.toString(e.getMessage(), "job failed"));
        } catch (final RuntimeException e) {
            logger.log(Level.INFO, "processJob: job will be retried", e);
            if (job.attempts() < job.options().maxRetries()) {
                final var delay = backoffPolicy.delayFor(job.attempts());
                storage.markRescheduled(
                        job.id(),
                        Objects.toString(e.getMessage(), "job failed (will be retried)"),
                        delay);
            } else {
                storage.markFailed(
                        job.id(),
                        Objects.toString(
                                e.getMessage(),
                                "job failed after %s attempts".formatted(job.attempts())));
            }
        }
    }
}
