package uk.co.berdnik.slimjobrunner.core.api;

import static java.util.Objects.requireNonNull;

import java.time.Duration;

/**
 * Per-job options.
 *
 * @param maxRetries how many times the job is retried after a failure, so it is attempted at most
 *     {@code maxRetries + 1} times. A run that timed out (see {@code maxTimeout}) counts as a
 *     failure.
 * @param maxTimeout how long a node keeps its claim on a running job. It is not enforced on the
 *     handler, which is never interrupted. Once it passes, the job is taken for orphaned and
 *     requeued, even if the handler is still running, so set it well above the longest expected run
 *     time. It is also how long the job of a node that died waits before it is retried. See {@link
 *     JobHandler} for the delivery guarantees.
 */
public record JobOptions(int maxRetries, Duration maxTimeout) {
    public static final JobOptions DEFAULT = new JobOptions(10, Duration.ofMinutes(1));

    public JobOptions {
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries < 0");
        }
        if (requireNonNull(maxTimeout, "maxTimeout").isNegative()) {
            throw new IllegalArgumentException("maxTimeout < 0");
        }
    }
}
