package uk.co.berdnik.slimjobrunner.core.api;

import static java.util.Objects.requireNonNull;

import java.time.Duration;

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
